# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed (breaking): a pattern at its maximum keeps the partial matches whose events are on their way

A pattern holds a maximum of open partial matches (10,000, `Program::set_max_runs`), and
those that wait for a source that lags count in it past their `within`. At that maximum it
lets go first of those that nothing can complete any more, then of those past their
`within` whose next event is not on its way: its source is in time, or has been read over
half of the `within` already. Where none can go, it opens no new one ([Timeout
Handling](docs/guides/sase-patterns.md#timeout-handling)).

- `runs_dropped` counts each partial match that is not opened, and each that is let go of
  and whose source then gives an event from between its start and its end. The alerts of
  those may be missing: a larger maximum, `.partition_by()` or a shorter `within` gives the
  rule room. The count can be far above the number of alerts missed.
- Below its maximum, a pattern gives the same results at the same calls.
- A snapshot does not say how far behind each source comes, nor what made room before it: a
  program restored at its maximum learns the first within a few events, and does not count
  the second.

### Changed (breaking): a duration and a date are read, and given out, in milliseconds

- **What reads the output of the engine has to change.** A duration leaves it as its
  number of milliseconds, and a date as its milliseconds since 1970, at every level of
  a list or a map: in the JSON of an output, `Emit::to_json()` and a serialized `Value`,
  in the lines of `varpulis simulate`, and in what a `.print()` or a `.log()` writes.
  `90s` is `90000`, `1500us` is `1.5` and 2020-01-01 is `1577836800000`. JSON had the
  nanoseconds: take away the division by 1,000,000. A `.print()` and a `.log()` wrote
  `90s`, as `to_string(90s)` still does. In memory, `Value::Duration` and
  `Value::Timestamp` hold nanoseconds as before, and a snapshot has its own form: one
  that was saved before is restored.
- Beside a duration or a date, an operator reads a number as milliseconds, those of a
  date since 1970, and a text as the duration or the date that it writes. The operators
  are `==`, `!=`, `<`, `<=`, `>`, `>=`, `+`, `-`, and `in` and `contains`, which compare
  as `==` does. So `b.timestamp - a.timestamp < 2s`, `match_duration_ms > 500ms` and
  `timestamp >= @2026-01-01T00:00:00Z` load, and are true when they say so. A step reads
  them as a `.where()` does, and so do a `.having()`, a function and a constant. The
  comparison is exact, past 2^53 too.
- `+` and `-` give a number of milliseconds for a duration and a number, `2s - 5000` being
  -3000, and a date for a date and a duration or a number. A date taken from a date or
  from a number leaves a number of milliseconds.
- A text writes a duration as VPL does, `"5s"`, and a date as VPL does after its `@`,
  `"2026-01-01"` or `"2026-01-01T08:30:00Z"`, or as RFC 3339 allows, with a fraction of
  a second or a space in place of the `T`. One that writes neither has no value beside a
  duration or a date, with `==` and `!=` too: a `.where()` drops its event, and counts
  it in `filters_without_value`.
- A field declared `duration` or `timestamp`, and one of a struct, is read so by the
  operator beside it, whichever of its names is written, `a.at` or the `a_at` of a
  match: with `at: timestamp`, `a.at < b.at` compares two dates, where the event has
  two texts, and `.increasing(at)` takes the events in the order of their dates. To the
  operator a text there is the duration or the date that it writes, and nothing else:
  `at + ring` past the year 2262 has no value, and neither has `ring < at`. One that
  writes neither is a text. The field keeps what came. `Expr` and `MonotonicOp` of
  `varpulis-core` have a variant `OfTimes`, which the checker writes for such an
  operation.
- Refused at load (E062), with what to write: a number and a duration or a date both
  written out, added or subtracted (`5 + 2s`), a duration or a date beside a boolean, a
  list, a map or a text written out that writes neither (`5s > "soon"`), and a time
  divided into seconds, minutes, hours or days beside one of the two
  (`(b.timestamp - a.timestamp) / 1000 < 5s`).
- A constant holds what its text gives in an `.emit()`. Where one side is computed, a
  number beside a duration or a date is milliseconds there too: `const K = 1 + (2s - 1s)`
  loads and holds 1001, alone as under `??`, `is null`, `and` or a comparison.
- As values, a duration, a date, a number and a text stay four: `[2s] == [2000]` is false,
  and they are four keys of a `.partition_by()` and four elements of a `unique()`.
- A join's `.on()` reads a key that a source declares `duration` or `timestamp` as
  `==` does: `"2025-12-01T10:00:00Z"` and `"2025-12-01T11:00:00+01:00"` are one key,
  and so are `"5s"`, `"5000ms"` and `5000`. One equality that declares a time has
  every source read by it, and a join restored from a snapshot files its events so.
  Keys of two kinds, a duration and a date, and keys that nothing declares are the
  values that came: a join that wants those of a field declared a time leaves its
  declaration out ([Keys That Are Times](docs/reference/joins.md#keys-that-are-times)).

### Fixed: `substring`, `range`, `split` and `to_float` read their arguments as the rest of the language does

- `substring(s, start, end)` is the slice `s[start:end]`: a position past an end of the
  text stops there, where it had no value, and one below 0 counts from the end. It
  truncates a float, and so does `range(start, end)`, as `start..end` does. One past the
  64-bit integers is refused where the program writes it (E062).
- `split(s, "")` is the list of the characters of `s`, without the empty text that came
  before the first and after the last.
- `to_float(true)` is 1.0 and `to_float(false)` is 0.0, as `to_int` gives 1 and 0.

### Fixed: the smallest integer has a remainder by -1

- `-9223372036854775808 % -1` is 0, in a constant, a `.where()` and an `.emit()` alike.
  `% 0` has no value, and neither has `/ -1` of that integer, which no integer holds.

### Fixed: a run past its `within` counts nothing

- An event stamped past the `within` of a partial match adds nothing to
  `filters_without_value` for it, though a pattern that ends on a `NOT` holds it until a
  clock passes its end. A program restored from a snapshot counts the same.

### Added: the condition of a step reads its event by its type

- In the `where` of a step on `Transfer`, `Transfer.amount` is the `amount` of the
  event that the step judges, as in the `.where()` of a stream on `Transfer`, and
  `Transfer.Transfer.x` the entry `x` of an object `Transfer` that it carries. So it
  is in a `.not()`, in an `and` and an `or`, and in a `.where()` between two steps. A
  step on a stream that only filters reads its event by the name of the stream and by
  the type at its source.
- A type names the event judged where no other event that the condition can read is
  written with that name. After a step on `Transfer`, and in a closure on it, which
  reads the last event it took, the name is of two events and is refused (E039), with
  how to write each: `amount` and `t.amount`. The alias of a step comes before the type
  of another, and so does a field that the event declares.
- `Transfer.event_type` compared with a type that the event judged never has is warned
  of (W065), as `event_type` is.
- Where many runs wait, write the key by the field alone, `user_id == l.user_id`: an
  event finds its runs by it, and `Transfer.user_id == l.user_id` is read by each run.
- The `where` of a step on the matches of a join reads the event of a source by the
  name of that source, `J where Payment.id == 1 as m`, also before a step on `Payment`.

### Added: a step is read by the name of its match and its own

- `m.b` is the step `b` of the match that `m` is, wherever a step is read by its
  events: `sum(m.b.v)`, `avg()`, `min()` and `max()`, `count(m.b)`, `m.b.LEN`,
  `first(m.b).v`, `m.b[1].v`, `collect(m.b.v)`, `stddev(m.b.v)` and the others give
  what they give over `b` on the match itself, and `m.b.v` is of the last event of a
  closure. The match `m` is one that a step took, `Matches as m -> Refund as r`, a
  source of a join, or that of a stream by its name, `Matches.b`, as it was already
  by the alias of a source, `Matches as m`.
- `sum(Payment.amount)`, `avg()`, `min()` and `max()` of a number of a source of a
  join, or of its time, are that number, `sum(m.Payment.amount)` too.

### Changed (breaking): an operand of an `and` or an `or` reads its event by its type

- In an operand on a stream `F` that only filters, `(F where F.x == 1 as f and B as b)`,
  `F.x` is the field `x` of the event that the operand judges, as in a step of a
  sequence, and the entry `x` of an object `F` where the event has no such field. Write
  `F.F.x` for the entry; where the type of the event declares `F`, `F.x` is the entry.
- What has no value there is refused at load, as in a sequence: an aggregate over the
  event judged, `sum(C.x)` in an operand on a filter of `C` (E053), where `C.x` is the
  number, and a field that the `.emit()` of a stream `E` does not give, `E.z` (E055):
  give it in that `.emit()`.
- In a step on a filter of a declared type `C`, `C` alone is the event judged, as in a
  step on `C`: `is_large(C)`. Declare a field `C` of that event to read it.

### Changed (breaking): each event of a closure waits for its own

- Under `.each()`, the default, what comes after a closure and reads its event is
  asked of each of its events. `Login as l -> all Purchase as p -> Refund where
  order == p.order as r` gives a match for each purchase, at the first refund of its
  order, whatever the order of the refunds, until the `within`. An absence
  (`NOT Refund where order == p.order`) and a `.not()` are each event's own too:
  the match of each purchase that no refund answered. In a pattern with two closures
  it is each event of the second that waits, and the first is read by its last event.
  For one match, by the last event of the closure, write `.longest()`.
- A `.where()` after the pattern that reads the closure's event says which of its
  events give a match, and is judged as in the step: `.where(r.order == p.order)`
  gives what `Refund where order == p.order` does. An event that fails it waits for
  nothing, so a later step takes no event for it. To filter the matches as they come,
  write the condition after an `.emit()`, in a stream that reads this one.
- An absence, or a `.not()`, that says the same of all the events of a closure ends
  the run, closure included, in whatever form its condition is written: it reads none
  of them, or a field that has one value in all of them. The key of `partition by` has
  one, and so has a field that an `==` holds equal to a constant, to a value of an
  earlier step or to itself in the event before, in the closure's own `where` or in the
  filter of the stream that it names. One that an `==` holds to one time, which `2000`
  and `"2s"` both write, has one for a comparison that reads it alone, where its type
  declares it `duration` or `timestamp`. A `.not()` that fits whatever the closure takes
  ends the run too. In a closure that ends the pattern, which gives a match as each of
  its events comes, a `.not()` that reads the event ends the run only then.
- An event past the twenty that a closure lists waits for nothing. Where what comes
  after the closure asks each of its events, `losses().closure_events_unasked` counts
  those past the list.
- The matches of one event, and those of one deadline for each key, come in the order
  their runs started.
- Under `.subsets()`, a step, an absence or a `.not()` that reads the event of a
  closure, in a field that does not have one value in all of them, is refused (E056).
  Write `.each()`, `.longest()`, or the condition in a `.where()` after the last step.
- Two closures under one alias are refused (E057). Give each its own.
- `varpulis check` warns (W039) about an operand of an `and` or an `or` after a closure
  that reads its event: the operand reads the last one that waits.
- A snapshot in which events of one closure wait apart is of version 3, which an
  earlier release refuses. One that an earlier release wrote is read, and the runs
  in it go on by these rules, for the events that come after the restore. Put back in a
  program that changed, whatever it asks and whatever its mode, an event that waits no
  more gives no match, and the others go on.

### Changed (breaking): a host says when an event came, and silence is counted on it

`Program::feed_json_at` and `Program::feed_at` take the arrival of an event: when
the host's bus stored it, say ([The time of an
event](docs/language/syntax.md#the-time-of-an-event), [A live
host](crates/varpulis-engine/README.md#a-live-host)).

- An event is never read at a time later than its arrival. One that a machine
  whose clock is ahead has stamped is read when it came, and takes the clock of
  its type no further. It counts in `losses().times_ahead` when it is ahead by
  more than a minute. An event with no time takes its arrival.
- Under an idle grace, a type is silent from the arrival of its last event to
  that of the event at hand, and what the silence has closed by then comes out
  before that event is read. A backlog read at once gives what the live run
  gives, however often the host ticks, and so does a program stopped anywhere
  and restored: a snapshot keeps the arrivals. The type of a `timer()` that the
  events fire (`TimerClock::EventTime`) is never silent: what waits for it comes
  with its next event.
- `Program::tick_at` and `Engine::tick_sync_at` take the time, a `DateTime<Utc>`
  on the clock of the arrivals, in place of an `Instant`; one before the last
  moves nothing back. `Program` refuses a tick or an arrival outside years 1677
  to 2262 (`Error::Time`). `Program::tick` goes by the clock of the machine as
  the program first read it, then by the time that has gone by since: a clock
  that is set closes nothing.
- A host that gives no arrival and sets an idle grace has its events come as it
  feeds them: one stamped later than the clock of the machine shows is read at
  that clock's time. With neither, the clock of the machine counts only for an
  event that has no time.
- `LossCounters` has a field `times_ahead`. `Engine::process_batch_sync_at` and
  `EventDecoder::decode_at` are the same for a host that drives an engine itself.

### Changed (breaking): a constant is held once, and names no result

- Every place that reads a top-level `let` or `const`, in a stream, a pattern, a
  function or another constant, reads the one value that the program holds, and
  every place that reads an entry of it, `SITES.eu`, the one in it. A hundred
  streams that look a host up in a list of 10,000 hold that list once, and no
  evaluation builds it: `in`, `len()`, an index or a `for` over it takes no step
  for its elements but those that it looks at. A range in a constant, `8..18`, is
  made where it is read, as one written there is, and an entry beside it is read
  without it. The path to an entry is followed once, when the program loads; a key
  that the event gives, `HOURS[country]`, is looked for on each event.
- The name of a constant is refused (E018) wherever the event that is read holds
  a result of that name, and the message says what gives it. So it is after an
  `.emit()`, an `.aggregate()` or a `.select()`, by place too (`.select(total)`),
  in the stream, in one that it reads, in a source of its `join()` and in the
  match of an `all Trade as t`; for a step of the pattern or of the matches that
  are read; and for a field that a function emits or that an `.emit as T(...)`
  gives, the event before it where it names no field, where no `event` declares it.
  Rename one of them. An alias says which of the two is read: `Sums.total` is the
  result.
- `varpulis check` warns (W018) about a constant that has the name of a field which
  the `event` of a source declares, where a stream reads it on the match of a
  `join()`, as on the event itself: the constant is read, and `Sale.limit` is the
  field. So it does on the match of a pattern, which holds the field `amount` of its
  step `t` as `t_amount`, and its time as `t_timestamp`: the constant `t_amount` is
  read, and `t.amount` is the field. An event that an `.emit as T()` gives on, as it
  is, has its fields for the stream that reads `T` too.
- A constant named `timestamp` or `event_type`, or as a field that every match has
  (`match_count`, `match_duration_ms`), is refused at its declaration (E018), once a
  stream reads that name where the event, or the match, has it.
- Where constants alone decide a condition, what it leaves out is not judged:
  the other side of an `and` or of an `or` (`LIMIT == "none" or n > LIMIT`), the
  branch of an `if` that it does not take, the body of a `while` that it never
  enters (`while DEBUG:`), and a stream whose `.where()` it makes false. All the
  rest is judged as if the program wrote the value of the constant in the place of
  its name, so `MODE > 1` is refused (E062) for a `MODE` that is a text, and a
  message quotes the name.
- A constant nests lists and maps 64 deep at most, as any value does. One deeper
  is refused at its declaration.
- `Expr` of `varpulis-core` has a variant `Constant`, which holds what the program
  writes there and what the constant holds; `Expr::literal` gives the literal that
  an expression is, whether the program writes it out or names a constant.

### Changed (breaking): a pattern gives its matches one at a time, and each pays while it is held

- The matches that an event completes, or a deadline, or the end of the input,
  are made one at a time: each goes through the operators after its pattern
  before the next one is made. What one event holds follows what it gives, and
  not how many matches it has. The results are the same, in the same order, as
  long as no budget runs out; the lines that a `.print()` and the `.log()` after
  it write come match by match.
- A match, and the result of a join, takes from the budget of its input event
  ([ADR-009](docs/adr/009-evaluation-budget.md)): a step for each field and for
  each event that it is made of, and its bytes for as long as something holds
  it. The result of an `.aggregate()` takes its bytes, and no step. Where one
  stays past the event, in a pattern, a join or a window below, or goes out as
  it is, by a `.to()`, it takes the size of its names and values too, written
  out in full. One that finds too few bytes left is not given, and counts in
  `calls_cut`; so does each one left once the steps have run out. The pattern
  itself goes on as after any other match.
- A closure and a step before or after it under one alias,
  `all A as a -> B as a`: each match has the events of both, and there is one
  for each event, or each subset, of the closure alone.
- The names that a stream gives to the fields of its matches, `a_x`, are made
  once for all the matches of an input event, which pays for each once. A stream
  keeps up to 64 KiB of them for each step, for the events to come.
- Each event that a window gives brings 2 KiB beside its 5 000 steps to the input
  event that closes or fills the window: `.window(1h)` then `.partition_by(ip)`
  gives a result of a few fields for each address, however many there are. Those
  that an input event put in a count window itself bring neither: its budget
  bounds the matches that it completes where such a window follows the pattern
  too.
- Gone from `varpulis-sase`, whose `Matches` makes the matches of a run one at a
  time: `KleeneCapture::combination_count`, `node_count`, `iter_combinations`,
  `event_count` and `deferred_predicate`, and `State::postponed_predicate`. A
  condition is judged as an event reaches its step. The crate has no dependency
  on `varpulis-zdd`.

### Added: the alias of a step is its event

- The alias of a step, read alone, is the event that the step took, as a map of
  its fields, its `timestamp` and its `event_type`: what `last(o)` gives. A
  function of the program takes it, `is_valid(o)`, an `.emit()` gives it,
  `.emit(order: o)`, `o["amount"]` and `keys(o)` read it, and `o == p` compares
  two. It is null where the step took no event, on one side of an `or`: `p is
  null` holds there.
- So is the name of a source on the match of a join, `Payment is null` in a
  `left_join`; so are the alias of the event that a stream reads and, once it is
  declared, its type, and in the condition of a step the type of the event it
  judges, `Payment where is_large(Payment) as p`. `m.Order` is the event of
  `Order` in the match that `m` is, and `m.Order.amount` a field of it: by the
  name of the stream that makes the match, by an alias, and by that of a step
  which took it.
- A field of the event at hand comes first: one that its type declares, that an
  operator gives, that every event has, `timestamp` and `event_type`, or that is
  the key of the pattern. An event that nothing declares may have a field of any
  name: compared, computed with, tested for null, read by a key or by a built-in
  function, or given under its own name, the name is that field, and but where it
  is compared or computed with, a warning says so (W055)
  ([An event by its name](docs/language/syntax.md#an-event-by-its-name)).
- The body of a function reads the fields of the event it is called for, and no
  event by its name (W055): give it the event as a parameter, `is_valid(o)`.
- The alias stands for the event until an operator gives other fields. After
  `.select(total: o.amount)` it is refused (E055), and `.select(o, total:
  o.amount)` gives the event too.
- The alias of a closure is several events, and is refused alone (E055):
  `last(b)`, `collect(b)` and `count(b)` read them. So is the alias of a `NOT`,
  and in the condition of a step its own, which is bound once the event is taken,
  and that of a later step.
- `b["x"]` is `b.x`, for a step `b`, also in the key of a trend: `g == first["g"]`
  makes a group for each `g`.

### Changed (breaking): what `==` holds equal is one value, one key, one element

- An integer and a float are compared as the numbers they are at every level of
  a list, a map or a struct, as they are alone: `[7] == [7.0]` holds, and so
  does `{"a": 7} == {"a": 7.0}`. This is one rule for `==` and `!=`, `in`,
  `contains`, `unique`, the condition of a step, the key of a `.partition_by()`,
  of a `partition by` and of a join's `.on()`, `count_distinct`,
  `count(distinct())` and `distinct_count`
  ([What is equal is one value](docs/language/operators.md#what-is-equal-is-one-value)).
- A rule keyed by a list or a map that carries one number now as `7`, now as
  `7.0`, has one key for the two: one window, one set of runs or one side of a
  join, whose results count the events of both. Such a rule gives fewer results,
  each over more events, and a sequence or a join also matches across the two. A
  rule keyed by a number or a text keeps its keys.
- Past 2^53, where a float no longer holds every integer, `==`, `!=`, `<`, `<=`,
  `>`, `>=` and `sort` compare the exact numbers: `9007199254740993` is greater
  than `9007199254740992.0`, and equal to no float. `sort` leaves two equal
  numbers in the order of the list, `0.0` and `-0.0` too.
- For `count_distinct` and `distinct_count`, over a window as over a step, `7` and
  `7.0` are one element, alone as in a list, and a null is none. The count of
  nothing is 0 under each of their names, for a field that no event has too:
  `distinct_count(b.nope)` is 0.
- A count window by key, `.partition_by(k)` with `.window(3)`, forgets a key once
  its window has given its result and holds nothing, and a count window takes
  memory for the events it holds, whatever its size.
- A snapshot of an earlier version restores. Where it holds two windows for what
  is one key, their events go into one, in the order of their times: a count
  window that then holds its size or more gives its first events with the next one
  of the key, and a sliding count window keeps the last events that it can hold: a
  line of the log says how many that leaves in no result, at the most. The runs of
  a pattern go on in the order that they began in.

In `varpulis-core`, `Value::vpl_eq` is this equality, `Value::vpl_cmp`, which is
new, the order that `<` and `sort` follow, and the hash of a `Value` and of a
`PartitionKey` agrees with both. Rust's `==` between two `Value`s still tells `7`
from `7.0`.

### Changed (breaking): a name alone is the event whose type is declared without it

An alias, or the name of a type or of a source of a join, is the event where the
event read is declared, and declared without a field of that name. It is so in
whatever takes a value: `.emit(user: user)` and `.select(user)`, `user is null`
and `user ?? 0`, `user["id"]`, `len(user)`, `coalesce(user, 0)`, a list, a map,
an argument, `last(user)` in an `.aggregate()`. Nothing is said of it at load:
declare the field in the `event` if your events carry it. An alias that stands
for no one event there, that of a closure, of a `NOT`, and in the condition of a
step its own or that of a later step, is refused in these forms (E055).

```vpl
event Login:
    id: int
    user: str

stream Logins = Login as user
    .emit(user: user)
```

With `user: str`, `Logins` gives the field `user` of each login; without that
line, the login itself. Compared or computed with, `user == "ann"`, it is the
field either way, and one that is not declared is warned about (W034).

### Changed (breaking): a snapshot writes each event once

A snapshot has one list of events, and each is in it once, however many windows,
partial matches, joins and matches hold it: they name it by its place. After a
restore they share it, as they do in the program that took the snapshot. A
window, a partial match and a join of the same thousand events write a thousand,
and take as much memory after the restore as they took before the snapshot.

- **An earlier version of Varpulis does not read this snapshot.** One that holds
  an event is of version 3. Before you go back to an earlier version, take the
  snapshot away: each rule then starts from the events it reads next, or has its
  state back from those you feed again, as far back as `Program::reach` says.
- A snapshot of v0.11.0 restores, and its events are written once from there on.
  A partial match in it has one list for all its closures: the names, the steps
  that read their type and the closures' conditions tell which closure took each
  event, also where a closure has no name, or has that of the step beside it.
- A partial match that stands at an absence right after a closure, with an event
  that the closure did not take, is over: an earlier version can write one, which
  a restore drops, and puts back all the rest.
- A snapshot that names an event it does not have, or that has one which nothing
  in it holds, is refused. So is one with a match that comes through more streams,
  each reading the one before it, than the program has and a hundred more.
- A session window by key that a snapshot gives no clock, as one of an earlier
  version does not, or as its stream was added since, starts at the clocks of the
  types that feed it: an event that comes too late by them opens no session.
- In `varpulis-runtime`, `EngineCheckpoint` has a field `events`, and what held a
  `SerializableEvent` holds a `HeldEvent`: a place in that list, or the event, as
  v0.11.0 wrote it. `checkpoint()` of a window, of a join, of `RunCheckpointExt`
  and of `SaseCheckpointExt` takes the `EventList` that they share, and
  `restore()` and `from_checkpoint()` the events of the snapshot, which
  `shared_events()` gives. `EngineCheckpoint::validate_and_migrate` gives a place
  to each event of a snapshot of v0.11.0, and is no longer a `const fn`.

### Changed (breaking): a snapshot is put back whole, or refused with what differs

`Program::restore` compares the whole of a snapshot with the program before it
puts anything back. A snapshot that holds something the program has no place for
is refused, and the program stays as it was. The error (`Error::Snapshot`) names
the stream and what to do next, and says of a window or of a join what it was
and what it is:

```text
snapshot: the window of `Burst` was `Login.window(5m)` when it was taken, and is `Login.window(10m)` in this program. Start without it, or feed the events again, as far back as `reach()` says, if it gives a length
```

- Refused: a match that had begun, of a pattern with other steps, other aliases
  or another key, or that the engine builds another way; an event of a window of
  another kind, length or key, or over another type or another pattern; an event
  of a join of another kind, of other sources or by other keys, or with another
  window, lag or delay; an event that waits for a stream that does not read its
  type, or that reads each event as it comes, or that came too late for a filter
  that is gone; any of these of a stream that the program does not have; a
  snapshot that was cut short, or whose parts do not agree with one another.
- What can change between the two: a condition, a `.not()`, an `.emit()`, an
  aggregate, a constant, the selection mode of a pattern (`.strict()`,
  `.stnm()`, `.stam()`) or its emission mode (`.each()`, `.longest()`,
  `.subsets()`), a `.within()`, the period of a timer, the `.watermark()` or the
  `.allowed_lateness()` of a pattern or of a window, a stream added, a rule that
  holds nothing, removed or changed; what has been let in, and what a stream has
  given, stays as it was. What was begun goes on, until the deadline it had,
  under the program as it is now; a match that holds an event which a `.where()`
  after the pattern refuses is dropped. A rule that held nothing and changed
  starts as one that is added does, and a timer that has another period starts
  its schedule at the time of the snapshot.
- A snapshot of an earlier version does not say how its patterns are built, what
  its windows read nor how long they are, nor the lag and the delay of its joins.
  It is judged by what it holds, and a program of the same source takes it back.
- `Program::reach` says how far back the events go that a program can still
  need, where they come in order within their type, or late by no more than the
  `.watermark()`: its longest `.within()` or join window, or twice the window of
  an outer join, with that `.watermark()`, and along the streams that read one
  another, their sum. A host whose snapshot is refused, or lost, feeds again
  what it kept of that length, and of how much later its events can come, drops
  what comes out of it, and has the state back. It is `None` where no length is
  enough, as for a window, which opens where the one before it ended.
- A restore builds what a closure took once, however many events that is.
- `StoreError` has a variant `Unfit`, and is `#[non_exhaustive]`.
  `WindowCheckpoint` and `JoinCheckpoint` have a field `shape`,
  `SaseCheckpoint` a field `layout`, and `TimerCheckpoint` a field `every_ns`.

### Fixed: a suggestion counts characters

The name that a message suggests in the place of an unknown one is the closest
by the number of characters that change, whatever bytes they take: `duree`
suggests `durée`.

### Changed: an event costs a pattern less where nothing of it is open

An event that comes while a pattern has no partial match open, or none for the
event's key, can only start one, and the rest of the pattern's work is left out.
With eighty rules over two types and nothing open, an event takes 30 % fewer
instructions; 25 % fewer where the rules are read by key. No result changes.

### Changed (breaking): what a sequence has read is still there for a source that lags

A sequence whose steps each take one event gives the matches of time order whichever
of its sources lags, where each source comes in its own order ([Timeout
Handling](docs/guides/sase-patterns.md#timeout-handling)). In `Login as l -> Upload where
user == l.user as u`, an upload read before the login that it follows is found once
that login comes, and the alert comes with the login. A rule whose first source lags
gives more alerts. An input in time order gives the same results at the same calls.

Absences at the end of such a sequence are judged the same way
([Absence](docs/language/operators.md#absence-not-b)). In `Order as o -> NOT Ack where
id == o.id`, an ack read before the order that it answers cancels that order as it
comes, and the alert of an order that no ack answers comes with the order, where its
deadline has passed by then. Where the orders lag, such a rule raises those that no ack
answers, and no other. What an absence forbids can come from several sources
(`merge()`), one behind another.

- What such a sequence reads for a step, or for an absence at its end, stays until the
  clocks of the steps before have passed it: about 100,000 events for a program, and
  10,000 for a step. The bound is counted as each step takes an event, so where the types
  are read one after another a program can hold several times that. A small event takes
  about 1 KB of memory, and 200 bytes of a snapshot: where the first sources are not read
  yet, 100,000 events held are 100 MB more, and 20 MB of a snapshot. On a live stream, an
  idle grace (`Program::set_idle_grace`) lets go of what waits for a quiet type.
- A pattern whose first type is rare, or never comes, reads the condition of each later
  step for each event of that step, as a partial match that waits there does.
- Past those numbers, the earliest go. A run that comes from before one that has gone
  takes a later event, or finds none, or gives the alert of its absence, and counts in
  `late_runs_cut`, a new count of `LossCounters`.
- In `A -> B -> C`, a partial match that waits for its B ends once the clock of B has
  passed its deadline, whatever has been read of C.
- Each source is taken to be in its own order. Where one is not, a match can have
  another event than it had, or be missing: a run takes the first event after its last
  among those read by then. For an event that comes behind a later one of its own type,
  `.watermark(out_of_order: ...)`, as long as its delay, keeps those that follow it.
- An event that a stream has read early, past the number that may wait
  (`Program::set_max_waiting`), is found too.
- Nothing changes for a pattern with a `.not()`, an absence that a step follows, an `and`,
  an `or` or a closure, nor under `.strict()`, nor under `.stnm()` where a later step takes
  the type of the first.
- A snapshot has what stays so, and one that was saved before is restored. In a rule that
  was edited since, a step takes back what its condition lets through now.
- `SaseCheckpoint` has a field `read_ahead`, and `SaseCheckpointExt::checkpoint` takes the
  clocks of the pattern's steps. In `varpulis-sase`, `SaseEngine::follow_step_clocks` takes
  a `HeldAhead`, the room that the patterns of one engine share, and `StepClocks` answer by
  the place of a type in `SaseEngine::asked_types`.

### Changed (breaking): what starts behind the clock waits as long as what starts in time

A partial match that an event of a slow key opens, behind the latest of its type,
waits as much longer as that event came late: it ends, or its absence completes,
once the clock it waits for has passed its deadline by that much
([Absence](docs/language/operators.md#absence-not-b), [Timeout
Handling](docs/guides/sase-patterns.md#timeout-handling)). Where every event of a
site comes ten minutes behind those of another, its sequences find their steps
and its acknowledgements cancel its alerts, with no `.watermark()`, while those of
the other keep coming. Which events join or cancel a partial match is still
judged by their own time against the `within`. An input in time order gives the
same results at the same calls.

- The lag of an event is counted from the latest event of its type that has been
  read, so it shows short by the time since the others' latest one: not at all
  where theirs come less often than the lag is long.
  `.watermark(out_of_order: 10m)` covers it whatever the rate.
- The alert of an absence that started late comes later, still dated at its
  deadline: after the alerts of other keys whose deadline is later. A window, in
  its stream or in one below, waits for it, once an event of the type that can
  cancel it has been read.
- An event stamped far ahead takes the clock of its type with it in a replay, and
  what the type starts after it waits that much longer; one whose arrival is known
  is read when it came. At the maximum of open runs
  (`Program::set_max_runs`), an absence whose deadline the clock has passed gives
  its alert, the earliest first; with `partition by`, at most as many stay open
  past theirs over all the keys.
- An event that lags more than the events before it in its partial match can
  still find it given up: `.watermark(out_of_order: ...)` covers that lag. On
  every type that a partial match of the pattern waits for, whatever step it is
  at, it covers as much of the wait too: only the rest of a lag makes one wait
  longer still.
- In a pattern that ends with an absence, a partial match that waits for a step
  is given up once the clock of that step has passed its deadline, as in any
  other.
- Under `.stnm()`, a partial match that starts with a closure lasts until the
  closure's own type has passed its deadline too: a failed login that comes late
  goes on with the attempts it belongs to, and starts no others.
- At the maximum of open runs, a partial match past its deadline that waits for a
  step gives its place to a new one, unless its next event is on its way. Where only
  the lag of its own events kept it open, its match could still come, and it counts in
  `runs_dropped`.
- `RunCheckpoint` has a field `late_ns`. In `varpulis-sase`, `Run` has a field
  `late`, and `Run::push_at` and `push_at_kleene` take an `Arrival`, when the
  event was read and how far behind its type it came. A host says the latter with
  `StepClocks::late_by`, and ends with `SaseEngine::end_lateness` what its clock
  has passed: `earliest_end` is the first time at which something is over,
  `has_late_waits` says whether something is over later than its deadline, and
  `let_a_late_wait_go` whether the last event ended such a wait.

### Changed (breaking): a trend past its `within` ends by its own readings

A trend (`.increasing()`, `.decreasing()`, a closure whose condition reads its
own alias) that ends the pattern, once its `within` has passed, gives its match
at its group's next event of the trend's type, or when the clock of that type has
passed its end. An event of another type does not end it: a reading that comes
late, but inside the `within`, goes on with the trend. A match that an event
completes comes at once, and a forbidden event read after it cancels nothing;
one that time completes waits for the clock of the types that can cancel it, that
of a `.not()` or of an absence after the trend, or under `.strict()` any the
pattern reads ([One run per
trend](docs/guides/sase-patterns.md#one-run-per-trend)).

- Over an input in time order too, some matches come at a later call, with the
  same date: in `Login as l -> all Reading.increasing(v) as r`, at the next
  `Reading` past the `within`, whatever `Login` comes first; with `-> NOT Reset`
  after the trend, once a `Reset` past it has been read, or at the end of the
  input. Until then the trend counts among the open runs.

### Changed (breaking): a condition after a pattern says which event the run takes

A `.where()` after the last step of a pattern is split at its `and`s, and each part
is judged on the last step it reads, as the `where` of that step is: the run waits for
the first event that passes. What no step can answer filters the match, and holds back
no other part ([Inline Stream Patterns](docs/guides/sase-patterns.md#inline-stream-patterns)).
`varpulis check` warns (W039) where a filter can lose the match of another event.

With `stream S = Login as l -> Transfer as t .within(1h) .where(is_large(t.amount))`, a
small transfer does not end the run: the first large one gives the match. For a rule
about the first transfer, whatever it is, say that no small one comes before:
`.not(Transfer where not is_large(amount))`. The run waits until its `.within()`, so more
runs are held: a pattern holds 10,000 at most, a new login then opens none, and
`runs_dropped` counts it. `.partition_by(user)` gives each user a maximum of their own.
A run restored from a snapshot of an earlier version goes if it holds an event that the
condition refuses.

### Changed (breaking): an outer join gives an event that nothing matched once, alone, when nothing can match it any more

A `left_join`, a `right_join` and a `full_join` give the pairs that the `join`
gives, and each event of a side they keep that is in no pair, once, alone
([Outer Joins](docs/reference/joins.md#outer-joins)). So
`.where(Payment.order_id is null)` after `left_join(Order, Payment)` gives the
orders that no payment matched, and nothing for one that a payment matched.

- An event alone is dated at the last instant another could match it, its time
  plus the `.window()` of the join. It comes out once the clock of the other
  source has passed that instant, or the newest clock has by more than the join's
  lag, and at the end of the input
  ([When an Event Comes Out Alone](docs/reference/joins.md#when-an-event-comes-out-alone)).
  An alert on it comes the window of the join later than its event.
- It waits for the join's `.watermark()` and `.allowed_lateness()` too. An event
  that comes later still, once the other one has been given alone, does not match
  it.
- The streams below read it in its place in time: a window below an outer join
  stays open while such an event can still come dated in it.
- An outer join closes on the clock, so it reads no session window and no count
  window whose events go on, through any chain of streams (E017). Give that
  window an `.aggregate()`.
- A snapshot keeps the events still to come out alone. Those that one of an
  earlier version holds are matched as any other, and do not come out alone.

### Changed (breaking): an `and` and an `or` take their events in whatever order they come

- `A and B and C` matches in each of its six orders, also when `B` and `C` read
  `A` and `A` comes last. An event that waits for a sibling waits in the run it
  opens and in those already open. A match comes once, from the run that its
  first event opened, and that event is always in it ([Both, in any
  order](docs/guides/sase-patterns.md#both-in-any-order-and)).
- A run holds at most 20 events that wait; past that the oldest leaves, but for the
  one that opened the run, and may miss its match. The log says so once for each
  `and` of a program, and `and_events_evicted`, a new count of `LossCounters`,
  counts each event that comes to a full run, once for each stream that reads the
  pattern: `Program::losses` gives it, and `varpulis simulate` a line at the end.
- An event that cannot be in a run's match is not taken by the run and does not wait
  in it. In `Login as l and Badge where user == l.user as b and Copy where user ==
  b.user as c`, a run that a copy opened takes the logins of its `user` alone: what
  the conditions have equal follows through any number of siblings. Another condition
  is judged as soon as what it reads is there. An event without a field that such an
  equality reads is in no match, and counts in `filters_without_value`. An option of
  an `or` that does not bind the alias a sibling compares with takes no event.
- An event that waits in an `and` is not taken until an operand takes it. In
  `Order as o -> NOT Cancel where id == o.id -> (Invoice where id == o.id as i and
  Shipment where invoice == i.no as s)`, a shipment of another invoice does not
  end the absence: the order cancelled after it gives no match. A cancellation that
  is read late, stamped before what waits, is judged alike. Under
  `.strict()`, an event that waited and that no operand takes ends the run. Under
  `.stnm()`, an event that waits opens a run.
- A `.not()` lets pass an event stamped before the one that opened the run, also
  while that one waits in an `and`. It cancels the run if an operand stamped at or
  before it comes later.
- Under `.strict()`, an event stamped more than the `within` before those that a
  starting `and` holds is hidden from the run, as an event out of order is.
- An `or` inside an `or` gives its match when one event completes two of its
  alternatives: that of the leftmost. The first of its alternatives to be
  complete ends its others, where it starts an alternative of the outer `or` too:
  in `((A or (A -> B)) -> C) or D`, an A ends the inner `or`, and a C is next.
- Under `.stnm()`, an event that starts an alternative of an `or` opens no run,
  though an absence before the `or` forbids it to the other alternatives.
- Under processing time, an absence gives its match at the first event that the
  pattern reads after its deadline, however busy the stream. With `partition by`,
  events of other keys can leave it up to 100 ms more.
- `sequence_steps_out_of_order` counts an event out of order that a step, an
  operand or an alternative not started yet could have taken. One for which only a
  started alternative has a place is not counted.

### Changed (breaking): a string, a list and a map are shared

- To keep a value that is already there, a string, a list or a map, counts one
  more holder of it, whatever its size: a field that a match, a join, a window
  or an `.emit()` passes on, an element, a literal, an argument, what a
  function returns. A match, a join and a window of events that carry a large
  value take no more time or memory than those of events that carry a small
  one, where no result gives that value: one that does is measured and written
  whole.
- An evaluation takes a step for each element of a list that it builds, and one
  for each element of a list that it emits: with a list that it keeps, it may
  give up to twice as many events as with one that it builds each time. What it
  gives to an event, to a top-level variable or to an aggregate counts whole, as
  it is written ([ADR-009](docs/adr/009-evaluation-budget.md)): the names of a
  map at their length, wherever the map stands, and a step for each element.
  `sliding_pairs` of 350 000 numbers gives as many lists of two, past the
  1 000 000 steps that a variable or an aggregate may take.
- The decoder keeps a few short strings, of up to 64 bytes, that come again
  and again, and shares them: the events that a window or a pattern holds
  have one copy of the same status or of the same host. It is the decoder of a
  `Program`, in `feed_json` and `read_json`: `event_from_json` reads each payload
  with one of its own, and shares nothing between two events.
- A list or a map of more than 256 elements that is the key of a
  `.partition_by()` or of a join is walked through once, to be hashed. Where
  results come by key, those of windows that end together or of the groups of
  one window, those of such keys come after those of the shorter lists and
  maps, in an order that is the same at each run and is not that of their
  elements.
- `Value::Str` holds an `Arc<str>`, `Value::Array` an `Arc<Vec<Value>>` and
  `Value::Map` an `Arc` of its map. A host builds them with `Value::str`,
  `Value::array` and `Value::map`, and `Value::from` takes an `Arc<str>` as it
  is. One that changes a list or a map in place takes it through
  `Arc::make_mut`, which copies it first when something else holds it:
  `Arc::make_mut(&mut items).push(value)`. `Expr::Str` of `varpulis-core` holds
  an `Arc<str>` too: `Expr::Str("a".into())`.

### Changed (breaking): each stream reads what it is given in time order

A stream that reads the results of a window or of an absence, and other events
beside them, reads them all in time order as they come, and not only at the end
of the input. An event waits while something dated before it can still be given,
and what waits is read in time order, whatever order it came in
([What a stream reads first](docs/reference/windows-aggregations.md#what-a-stream-reads-first)):
over a count of failed logins a minute, `Burst as b -> Success as s` finds the
success that follows a burst, whichever of the two comes out first. A rule
where nothing can come out of order, such as a filter, a sequence of input
events or a count over a count, gives the same results at the same calls, and
so it does beside a rule where events wait: only streams joined by what one
gives and the other reads wait for one another.

- An alert that depends on what waits comes once the clock has passed what is
  due before it. A live host sets an idle grace (`Program::set_idle_grace`)
  wherever a type can stay quiet: what waits for such a type is then read about a
  grace late, and without one, once the clock of that type moves.
- At most 10,000 events wait for one stream, a number the host can change
  (`Program::set_max_waiting`, 0 for none). Past it the stream reads on without
  waiting, and counts what it reads so in `losses().events_read_early`. The event
  that ends a wait has all that waited read in its call.
  `Program::waiting` gives, for each stream, how many events wait, since what
  time and for which type.
- A snapshot keeps the events that wait.
- A stream that gives events of the type of a `timer()`, and reads that timer,
  directly or through others, is in a circle, and the program is refused (E042).
- Where events also come from outside under the name of a stream, declare that
  name with an `event`: they are then put in time order among what the stream
  gives. Without it, a stream that has nothing else to wait for reads them as
  they come.
- The events that a window by key, or a sliding one, gives on without an
  `.aggregate()` reach the streams below it in time order, and not one key or one
  window after the other. With `stream Raw =
  F.partition_by(k).window(30s).emit(k: k, v: v)`, `Raw as a -> Raw as b` pairs
  each event with the next one in time, of whatever key. An event that several
  sliding windows hold comes once for each, side by side.
- A join of two windowed streams reads their results of one instant in the order
  the program declares the streams, whichever window closes first. Where the
  stream that a left join keeps is declared second, its result comes once, with
  the other's.
- Under `.strict()`, a closure that ends its pattern under `.longest()` or
  `.subsets()` waits at its deadline for the clocks of all the types the pattern
  reads, since an event of any of them can end it sooner.

### Changed (breaking): a step takes the events of a filter at their source

A step that names a stream which only filters takes the events of that stream's
source which the stream lets through, as if its conditions were written in the
step ([Steps That Name
Streams](docs/guides/sase-patterns.md#steps-that-name-streams)). It is so inline,
in a named pattern and in a `sequence()`, for a `NOT` and for a `.not()`, and
whether the stream is declared above or below. The stream may have any number of
`.where()`s, read another stream that only filters, and have a `.print()`, a
`.log()`, an `.alert()` or a `.to()`, which do their work once for each event.
One event takes one step of a match, and does not start a run and cancel it. One
that lacks the key of the `.partition_by()` counts once in
`filters_without_value`.

With `stream Big = Payment.where(amount > 1000)`:

- Under `.strict()`, a payment that `Big` refuses breaks contiguity. `Order as o
  -> Big as p .within(1h).strict()` gives no match when a payment of 10 comes
  between the order and a payment of 5000. For the first payment above 1000
  after the order, take `.strict()` out. A trend over `Big` (`.increasing()`,
  `.decreasing()`) ends at such a payment too.
- Under `.strict()` and with no `.within()`, `Big as a -> all Payment as b` is
  refused (E045), as with the condition in the step: the closure takes each
  payment, so nothing ends it. Write a `.within(...)`, or `within ...` in the
  `pattern`.
- `p.event_type` is `Payment`, the type of the event that the step took, and so
  is `p_event_type` of the match. A rule that compares it with the name of the
  stream writes the type, `p.event_type == "Payment"`, or what the stream says of
  the event, `p.amount > 1000`. `varpulis check` warns about a comparison with a
  type that the event never has (W065), and about a field and a key that the type
  of the source does not declare (W034, W035).
- An event fed under the name `Big` is read by the streams that read `Big`, and
  by no step.

To give a step events that have the stream's name for type, give the stream
results of its own: `stream Big = Payment.where(amount > 1000).select(id,
amount)`.

The `.watermark()` and the `.allowed_lateness()` of such a stream hold for the
steps that name it, and a stream with such steps may have an
`.allowed_lateness()` in each form. With a second `.where()`, or a `.print()`,
`.log()`, `.alert()` or `.to()`, and an `event Big` that declares a `float` which
`event Payment` does not, `Big` gives results of its own, which hold it, and the
step takes those. `Engine::add_filter` is refused on a stream that a step reads
its events through. The steps that name a stream share one reading of its
conditions for an event, beside the stream's own: past what the input event has
left, it counts in `calls_cut` too.

An evaluator of `varpulis-sase` answers for the stream:
`ExprEvaluator::lets_through`, with `Predicate::LetThrough`, takes the place of
`ExprEvaluator::eval_inherited` and `Predicate::inherited`. `AndState::waiting`
holds a `WaitingEvent` for each event, with the operands that may take it. In
`varpulis-runtime`, `DerivedStreamInfo` has `let_through` in the place of
`filter`, and `RunCheckpoint` a field `and_waits_for`.

### Changed (breaking): an operand of an `and` reads the event alone as it comes

An operand whose `where` reads a sibling's alias waits for that sibling. What the
`where` says of the event alone is read as the event comes, and an event that it
refuses does not wait. With `(A as a and B where size > 1 and id == a.id as b) ->
C as c`, a `B` of size 1:

- opens no run, and takes none of the 20 places of the events that a run keeps
  waiting;
- under `.strict()`, breaks contiguity when it comes inside a match, whether the
  `A` has come or not.

A `B` without a `size` counts once in `filters_without_value`, as it comes.

### Changed (breaking): a closure ends at the step after it, and counts its own events

- Once a closure (`all B`) has taken an event, each event is offered to the
  next step first. The first one that step takes ends the closure, also when
  the closure's own condition fits it: `Session as s -> all Auth as tries ->
  Auth where status == "ok" as ok` gives its match at the first success, with
  the failures in `tries`. It is so under every selection and emission mode,
  and whatever comes next: a step, an `and`, an `or`, or a step past an
  absence. The closure still takes its first event, whatever the next step
  says of it.
- The next step reads its condition first, so an event without a value that
  this condition compares with an earlier event (`price > a.limit`) counts in
  `filters_without_value`, also when the closure then takes it.
- A next step that can take what its closure takes reads its condition for each
  of those events, in each run that waits there. A run reads an equality with an
  earlier step (`k == a.k`) first, wherever it stands, and no more when it does
  not hold: give one to a condition that computes on an earlier event.
- A rule whose next step can take what its closure takes gives other matches:
  its closures are shorter, and the next step has the events it takes. For a
  next step that takes only what the closure refuses, say so in that step:
  after `all Reading where value > 10 as high`, `Reading where alarm == true
  and value <= 10`. Where the two conditions exclude each other, nothing
  changes. A trend (`.increasing()`, `.decreasing()`, a `where` that reads the
  closure's own alias) takes what continues it first, as before.
- An absence that ends the pattern completes a closure as a step does:
  `A as a -> all B as b -> NOT C` gives a match for each `B` under `.each()`,
  the default, one for each subset under `.subsets()`, and one under
  `.longest()`, all dated at the deadline. It is so of any pattern with a
  closure that ends on an absence, `A -> all B -> C -> NOT D` included. For
  one alert per run, add `.longest()`.
- Under `.strict()`, an event that neither the closure nor the forbidden step
  takes ends the closure before that absence, not the match: it comes at the
  deadline, as for `A -> B -> NOT C`. A pattern that ends on several absences,
  `A -> B -> NOT C -> NOT D`, waits for its deadline in the same way.
- Each closure of a pattern lists twenty events of its own, and goes on past
  them. `b.x`, `last(b).x`, `b_x`, `match_duration_ms` and the `where` of a
  step that reads `b.x` go by the last event it took. `count(b)`, `b[i]`,
  `collect(b.x)`, the aggregates and the matches of `.each()` are those of the
  list. `_kleene_truncated` is how many events the closures of the match took
  past their lists, added up.
- `match_count` is the number of events of the match, those a closure took past
  its list among them, and `match_rate` is that number over
  `match_duration_ms`. A match of `.each()` or of `.subsets()` counts the
  events it holds, and lasts up to the latest of them.
- A trend ends at its own first fall, however many points it has, and the
  next one opens there.
- `.increasing()` and `.decreasing()` find the same trends with an `as` and
  without, in a stream and in a named pattern.
- A run restored from a snapshot goes on with what each of its closures took.
  Of the events that a closure of v0.11.0 took past its list, `_kleene_truncated`
  and `match_count` have those taken after the restore.
- `RunCheckpoint` has a field `closures`. In `varpulis-sase`, `KleeneCapture`
  holds a list for each closure: `by_closure()` gives them, and `events()` is an
  iterator over all of them.
  `MatchResult` has a field `unlisted`, how many events of the match are not in
  its `stack`, and `NegationInfo` a field `ends_pattern`.

### Changed (breaking): an evaluation pays for its regular expressions

`regex_match` pays for its search in steps of the
[evaluation's budget](docs/language/syntax.md#what-an-evaluation-may-spend):
one for each byte it reads, and more for the work its pattern makes of it. Its
answers are the same, and a search takes the same steps each time it runs. On
a command line, most searches take fewer than 100, and one in a hundred more
than 500, of the million steps that an evaluation has.

A pattern that the program writes, as an argument, as a constant or in a list,
is compiled once, and costs an evaluation its searches alone. One that comes
from an event, or that the program builds, costs its compile too to each
evaluation that takes it. A program changes this:

- An evaluation that takes many patterns from an event, or builds them, may be
  cut and count in `calls_cut`: write the patterns in the program, or give the
  engine a larger budget (`CompileOptions::eval_budget`). Such a pattern takes
  64 KiB at most, and its compiled form 128 KiB: `\w{6}` is within it,
  `\w{10}` past it, and `[a-z0-9]{100}` far below. The browser build takes
  somewhat larger ones.
- A program whose patterns cost more than 2 147 483 648 steps to compile
  together is refused (E052): more than a hundred times what the 228 patterns
  of 2 398 detection rules cost. The compiled form of one takes 10 MiB at
  most: `\w{500}` is within it.
- E052 leaves alone the calls of a function that the program itself declares
  under the name `regex_match`.

A window or a session that gives its events brings 5 000 steps more for each: to
the input event that closes or fills it, for the operators, the aggregate, the
`.pattern()` and the streams that read them next (but for the events that it put
there itself), and to the matcher of the `.pattern()`, one evaluation that reads
them all. Once an input event has nothing left, a field of an aggregate that
would miss an event has no value, and counts in `values_left_out`: it is never
the value of a part of its window.

[ADR-009](docs/adr/009-evaluation-budget.md#a-regular-expression-pays-for-its-search)
gives what each part of a search and of a compile costs, and the limits.

### Changed (breaking): what an event carries

- The match of a sequence, or of a join, holds the events it is made of
  wherever it goes as it is: in a window, a `merge()`, the body of a
  function, a stream below. An expression reads them there as in the
  pattern's own stream: `count(b)`, `b[0].x`, `collect(b)`, `sum(b.x)`, and
  `Order.timestamp` of a join. The argument of an aggregate, a `.log()` and
  an `.alert()` read them too.
- A match that goes out whole, by a `.to()`, a `.print()`, a `.log()` or an
  `.emit()` with no field, has its own fields (`stream`, `match_count` and
  its kin), then those of its steps in the order of the pattern (`a_x`,
  `a_timestamp`, `a_event_type`), then its key. It does not have `_count_b`,
  `_first_b`, `_last_b`, `_events_b` nor `_agg_sum_b_x` and its kin: name
  what the host reads,
  `.emit(n: count(b), first: first(b).x, total: sum(b.x))`.
- `.emit()` with no field outputs each event as it is, under the stream's
  name: with its fields and its time. A stream that reads this one finds the
  same, the events of a match included. To output fewer fields, name them.
- An event given as a value, by `first(b)`, `last(b)`, `b[0]` or
  `collect(b)`, is a map of its fields that always has the event's time
  under `timestamp`, in milliseconds, and its type under `event_type`. An
  event with no usable time has no `timestamp` there, and a field named
  `event_type` comes before the type.
- A match carries the key of its pattern's `.partition_by()`, or of a named
  pattern's `partition by`, under the key's name: `.partition_by(user)`
  gives `user` to what comes after the pattern, the topic of a `.to()`
  included, and to the streams below. A `.window()` or an `.aggregate()`
  over the matches, in the pattern's own stream, is by that key, after a
  `.process()` too, whose events have to carry it. To count the matches of
  every key together, read them in another stream: `stream Pairs = P`, then
  `stream All = Pairs.window(1h).aggregate(n: count())`.
- With a key `user_id`, `user_id` reads the key on the match, and `user.id`
  the field `id` of a step `user`. A key named `stream`, `match_count` or
  `event_type` takes the place of what the match has under that name.
- `b.x` reads the field `x` of the last event the step `b` took, and has no
  value when that event has no `x`. A step that took no event has a
  `count(b)` and a `b.LEN` of 0. After the last step, a `.where()` with
  `b.LEN` filters the match, as one with `count(b)` does. Below a join of two
  matches, one with a step `b` and one with a source `b`, `b.x` is that of the
  first in the join that gives `x`, and `` `b.x` ``, in one name, the source's.
- `process.name`, on an event of type `process` that has no field `name`,
  reads the entry `name` of the object `process` it carries.
- A parameter of a function or of a lambda comes before a step of its name:
  in `collect(b).map(b => b.x)`, `b.x` is of each event of the list.
- `event_type` is read wherever `timestamp` is: in a condition, a step's
  included, as the key of a `.partition_by()`, in what an aggregate reads,
  in the topic of a `.to()`, of an event that a step took, and of the source
  of a join, `Order.event_type`. Both are keys. The type of a match, of an
  aggregate's result and of a join's is the name of their stream, in that
  stream too: `.print()` and `.log()` write it. A field named `event_type`
  comes before the type.
- The braces of an `.alert()` read what an expression reads of the event by
  that name: `{timestamp}`, `{event_type}`, `{a.x}`. The `data:` of a
  `.log()` is any expression, and `.print()` and `data:` call the program's
  functions.
- The alias of a source, `s` in `Reading as s`, names its event in the body
  of a function that the stream calls, too: `s.x`, and of a match `s.b.x`.
- `varpulis check` says nothing of `event_type` nor of `timestamp` on an
  event declared without them (W034, W035), nor of the names that a match
  has, `match_count` or `a_x`, in a `.where()` after the pattern (W035). A
  name such as `_count_b` is refused (E055), with `count(b)` to write.
- Refused at load too (E055): `count(b)`, `first(b)` and `last(b)` as an
  aggregate of a window, which goes over the matches: `sum(count(b))` is the
  number of events. And in the matcher of a `.pattern()`, `timestamp` or
  `event_type` alone: write `events[0].timestamp`.
- `meta.timestamp == first.meta.timestamp`, in the condition of a trend, is
  a key of its group, as any path into a field is.
- A run restored from an earlier snapshot gives its match all of this. The
  matches that such a snapshot holds, in a window or in a run, stay as the
  version that wrote it made them: they have its fields, `b_x` among them,
  and neither the events of their steps, or of a join's sources, nor their
  key. `b.x` and `count(b)` have no value on them, counted as any other, and
  one that a window takes by the pattern's key counts in
  `filters_without_value`. In a window of their own stream, their
  `event_type` is `SequenceMatch`.
- A user of the crates builds an `Event` with `Event::new` or the
  constructors beside it, `Event::from_fields_with_timestamp` for the three
  fields of a literal: the events a match is made of are beside them.

### Changed (breaking): a topic reads what an `.emit()` reads

- A name in the topic of a `.to()` reads what it reads in an `.emit()` written
  in its place: `Order.region` on the match of a join, `a.host` on that of a
  sequence, `Failed.reason` after a `merge()`, `meta.site` in an object that
  the event holds, a field by the alias of the source. Strings and such names
  are joined by `+`, `topic: "events-" + Order.region`
  ([The topic of a `.to()`](docs/language/syntax.md#the-topic-of-a-to)).
- `varpulis check` says of a name there what it says of it in an `.emit()`. A
  name that stands for an event is no topic alone (E055): an alias, a type, a
  source of a join, or the stream that is read. To send by the field of that
  name, write `topic: region.region` where `region` is the alias, or declare
  the field in its `event`. A program that declares a type declares each one it
  reads.
- A name joined to a string is refused at load (E061) where an operator before
  gives a number under it, `.aggregate(n: count())`, as where its type is
  declared one: name its text, `.emit(n_text: to_string(n))`.
- An expression that computes something is no topic: `topic: upper(region)` is
  refused at load (E061), with what to write.
- A parameter of a `connector`, of a `.from()` or of a `.to()` takes the entry
  of a constant that is a map, `url: BROKERS.eu`, in a list and joined by `+`
  too: `brokers: [BROKERS.eu, BROKERS.us]`, `url: "nats://" + HOSTS.eu`. It
  takes a map written there, `options: {"host": HOST}`.
- `ConfigValue` of `varpulis-core` has the variant `Expr`, and `TopicPart` the
  variant `Path`: a `match` on one takes an arm more.

### Changed (breaking): a field declared `float` holds a float

An integer that comes where a program declares a `float` is a float from there
on ([An Integer in a `float`](docs/language/types.md#an-integer-in-a-float)).
With `price: float`, the event `{"price": 5}` holds 5.0, and a rule on a rise
of 5 %, `price / a.price > 1.05`, reads whole prices as it reads decimal ones.

- It is so in a field of an event, one from outside or one the program makes,
  in a parameter and the result of a function, and in a `let`, a `const` or a
  `var`, each `:=` included. The type may hold the `float` further in:
  `float?`, `[float]`, `{str: float}`, a tuple, an alias, a struct, a field of
  the event that another extends.
- Where whole numbers come in such a field, an output writes `5.0`, and `/`
  gives a decimal quotient: write `to_int(price) / 2` for a whole one, or
  declare the field `int`.
- An integer past 2^53 in such a field is the nearest float: declare an id
  `int` or `str`. One past the 64-bit integers, which comes as the string of
  its digits, is the nearest float too. Any other value stays as it comes.
- Where the engine reads an integer, a float that equals one is that integer:
  `xs[2.0]` is `xs[2]`, and a field or a constant declared `float` can be an
  index
  ([Where an Integer Is Read](docs/language/operators.md#where-an-integer-is-read)).
  Any other float has no value there.
- A stream that only filters gives the events it reads as they come, and so does
  a chain of such streams. A `float` that the `event` of its name declares is
  refused there (E024), unless those events hold it already: their own `event`
  declares it, with the same type.
- A list, a map or a struct given to a parameter, a result or a variable whose
  type holds a `float`, `[float]`, is gone through each time: a step of the
  evaluation's budget for every four values.
- The key of a window's result is as the first event of the window holds it,
  7.0 when a 7.0 comes first. `7` and `7.0` stay one key.
- A snapshot of an earlier version restores. The events that its windows,
  sequences and joins hold stay as they were saved.

In `varpulis-runtime`, `PartitionedAggregatorState::apply` gives each key as a
`Value`, and `Engine::get_function` the types of a function as its calls read
them: `Any`, or none, for one that holds no `float`.

### Changed (breaking): the browser build's class reads events as a host does

`WasmEngine` runs a program as `varpulis simulate` and a host of
`varpulis-engine` do: the same events give the same results, to the last digit
of a float, but for calls that nest deep, and for a large pattern that an event
carries. Calls of functions nest
[64 deep in the browser](docs/language/syntax.md#functions) and 256 in the
command: an expression that goes deeper has no value, and a program that
computes one as it loads is refused. A page that uses the class changes this:

- Make an engine for each program: a second `load()` takes the place of the
  first program, which used to run beside it.
- Load a program before the first event: with none, `processEvent` and
  `processBatch` answer
  `{"ok":false,"outputs":[],"error":"no program is loaded"}`.
- Read an output's `timestamp` as RFC 3339 that ends in `Z`
  (`2026-01-01T00:00:00Z`), and the fields of its `event` by name: they come
  in the order the program writes them, a list or an object as it is.
- Give each event its time in one of its fields
  ([The time of an event](docs/language/syntax.md#the-time-of-an-event)):
  windows, joins, `.within()` and `timer()` go by it. An event without one
  has the time at which the page gives it.
- Call `finish()` after the last event: the time windows still open give
  their results.
- Match an error of `load()` or `validate()` on the text that `varpulis
  check` prints. A program that is refused leaves the one loaded before it as
  it was.
- Expect `validate()` to refuse what `load()` refuses, and to give `warnings`.
- Give `processBatch` an array of events only: with an element that is not
  one, the program takes none of them, and `error` names the element, then
  says what is wrong with it (`events[2]: event: ...`).
- Match an error of `processEvent` on the same text, as in
  `event: Missing event_type field (or a text under 'type', or an 'EventID')`.
- Expect an event without `event_type` to be read by its `type`, or by its
  `EventID` and its `Channel`.
- Read an integer past the signed 64-bit ones as the text of its digits, such
  as `"9223372036854775808"`.
- Read the parameters of a `.from()` and a `.to()` by name in `getTopology()`:
  the topic alone comes with its value.

`losses()` gives the counters of `simulate`, and `lastPanic()` the message of
a panic in any method. For a host, `Program` has `read_json`, `streams`,
`graph`, `set_trace` and `take_trace`.

A user of `varpulis-runtime` changes this: a `match` on `TraceEntry` takes a
`_` arm, and a node that `program_to_graph` gives has the names of a
connector's parameters, and the value of the topic alone.

### Changed: a computation gives the same number on every machine

The same program over the same events gives the same numbers on every machine
and in the browser, to the last digit and to the sign of a zero
([Math Functions](docs/language/builtins.md#math-functions-implemented)).

- `exp`, `log`, `log10`, `sin`, `cos`, `tan`, `pow` and a `**` that gives a
  float are computed by the engine itself, within one unit in the last place.
  Their last digit may differ from the one an earlier version gives on the
  same machine, and the last few of a float to a whole power, `rate ** 60`.
  From now on they are the same everywhere. A saved output that holds such a
  number, or a rule that compares one with `==`, may need the new digits.
- `min` and `max`, of two values, of a list, of a window or of the events of a
  step, put -0.0 below 0.0.
- A machine without AVX2 (an ARM server, the browser) adds the numbers of a
  `sum` or an `avg` in the order that one with AVX2 does. There, the last
  digits of a float `sum` or `avg` change; on a machine with AVX2, nothing
  does.
- What an evaluation may take in memory is counted in the sizes of a 64-bit
  machine everywhere: the browser cuts it where the command does, but for
  `unique`, which may compare a few elements more there, and for a large
  pattern of `regex_match` that an event carries, which it may take where the
  command does not. `ema(x, n)` takes in the browser every period that it
  takes in the command.
- `varpulis-core` depends on the crate `libm` at version 0.2.16 exactly, so
  that a host with a lock file of its own gets the same digits. Cargo builds
  one 0.2 of a crate: a dependency that asks for a later one of `libm` does
  not resolve beside it.

### Changed (breaking): a line of code is in a block above it, or is refused

- The lines of a block (`fn`, `if`, `elif`, `else`, `for`, `while`, `event`,
  `type`, `config`, the body of a declaration loop) are the lines of code under
  it that begin with the same blanks as the first of them, tab for tab and
  space for space. The first is indented further than the line that opens the
  block. A line that begins with the same blanks as the line that opened a
  block, or as the lines of a block further out, closes the blocks between.
- A line of code whose indentation is that of no block above is refused: give
  it the indentation of the block it belongs to. The error gives the line, its
  indentation, the block it is nearest to and what to write; what the grammar
  refuses further up is said in its place. The rule and an example are in
  docs/language/syntax.md, under "Blocks".
- A statement of a block, a field of an `event` or of a `type` and an item of a
  `config:` begin with the blanks of their block and no more, or are refused
  with the indentation to give them. A line that goes on with the one above it
  may be indented further.
- A statement is whole in one copy of a declaration loop's body, or outside the
  loop. A line after the loop that would go on with a statement of the body is
  refused, whatever it starts with (`+ 10`, `.where(...)`, `-> B`, `)`): indent
  it further than that statement, to be in each copy. A line of the body that
  would go on with the statement above the loop is refused too: write it above
  the loop.
- Blank lines and lines that hold only a comment may be indented in any way. A
  line of blanks is a blank line, whichever they are. The blanks right before
  the code of a line, after a comment, may be of any kind; between two
  comments, a blank is a space or a tab.
- `else :`, `if(x > 1):` and `if x > 1 /* why */ :` open a block.
- In a function, a line that starts with `for`, `while` or `elif` ends with a
  colon, or is refused with the form to write.
- The body of a declaration loop has a line of code, or the loop is refused.
- A type takes one `?`: write `int?` for `int??`.
- `preprocess_indentation` (`varpulis_parser::indent`) returns a `Result`: the
  line it refuses is its error.

### Added: a method in the condition of a source or of a step

- `A where s.starts_with("a") as a` and `-> B where s.len() > 3 as b` read as
  the same condition in `.where()`.
- The condition ends where an operator of the stream starts. A name that is
  also an operator's (`.log(`, `.first(`, `.within(`) is the operator's, unless
  it stands between parentheses. A name that is neither a built-in function's
  nor an operator's is refused, and the hint lists the operators a program
  loads with.
- `.emit as T (...)` may follow such a condition on its line.

### Fixed: types, lambdas and spans read as written

- A `?` is read after any type and wherever a type is written: `[int]?`,
  `{str: int}?`, `Stream<Reading>?`. The type of a field `tags: [str]?` is
  `Type::Optional`, as that of `name: str?` is.
- `() => x` is a lambda without parameters.
- The condition of a step of `sequence(...)` is read whole, an `or` in it
  included.
- A `.log()` on a line of its own after the condition of a source or of a step
  logs the stream, with a comment before it or not. On the line of the
  condition it is refused, whatever the condition ends with.
- A diagnostic on the last statement of a declaration loop's body covers that
  statement alone.
- A block without its lines, and a program that takes more rule calls than the
  parser makes, are refused with what to do.
- The editor's columns count characters: it underlines what is refused, and
  completes, on a line that holds an accent, a no-break space or an emoji.
- The editor colours a comment, a string and a name between backticks over all
  their lines, and the code before a comment as code. Its outline, its
  references, its completions and its hovers read no word of a comment or of a
  string.

### Changed (breaking): the checker reads a name as a run does

`varpulis check`, and the checks made when a program loads, look for a name in
the events that a run reads it on.

- The alternatives of an `or` may share an alias, `(Card as p or Transfer as
  p)`: `p.x` is read where either has an `x`, whatever the kind of each, in
  every operator, in a function and in the streams below. It is refused (E055)
  where neither can have one.
- An object that the event of a step holds is read through the match as it is on
  the event: `p.login_source.ip` for a step `p` that takes the matches of a step
  `login`, in every operator, in a topic and in the condition of a step, past a
  `merge()`, a `join()` or another match. `` p.`login_source.ip` ``, in one name,
  is the field `source.ip` of the step: it is refused (E055), with the name to
  write, where the event can have none, and W034 is given where its type is
  declared without it.
- A stream that reads the matches of another by an alias, `Matches as m`, names
  a step through it in every call: `count(m.b)`, `first(m.b).x`,
  `stddev(m.b.x)`, `collect(m.b).map(e => e.x)`. One that has no value is
  refused as on `b` (E053): `stddev(m.a.x)` of a step that takes one event,
  `sum(m.b[0].x)`, a field of one event. `sum(b?.x)` and `sum(m.b?.x)` are
  `sum(b.x)`, over each event of the step.
- `first(b.xs)` and `last(b.xs)`, for a step `b`, are the first and the last
  element of the list `xs`. `check` refuses them where `xs` is declared as no
  list (E046, E053), and warns (W055) where nothing says what it is, with
  `first(b).xs`, the field of an event, and `b.xs[0]`, the element, to write.
- A function reads the events it is called for, by the alias of the source, the
  type or the stream, and the steps and the fields of a match: a `var` that has
  such a name has no part in `b.x`.
- On an event of type `process`, or of any type that declares a field of its
  own name, `process.name` is looked for in that field: nothing is said where it
  is a map, and W034 is given where its type is declared without `name`.
- A name that neither the matches nor the results of a `merge()` can hold is
  refused (E055), and so is `` `Low.low` ``, in one name, where a stream reads
  `Low`: its field is `low`. As a key, `` .partition_by(`b.x`) `` of a step `b`
  is refused too, and `b_x` is the name to write.
- `.partition_by(p.source.ip)`, a path of three names or more, is refused (E092):
  a key is the name of one field, and the hint says where to give it one.
- After `.select(process: ...)`, `process.name` is the entry `name` of that
  field, whatever type has its name.
- In the stream of a pattern, `b_x` and `S.b_x` are looked for in the type of the
  step `b` as `b.x` is, in an `.emit()`, a `.where()` and the topic of a `.to()`
  (W034, W035). W034 is given too where two events may have the name and neither
  is declared with it: `Order.x` on a join of two matches that each have a source
  `Order`, `b.x` past a `merge()` of two matches that each have a step `b`.
- W034 and W035 look in every expression: `temprature ?? 0.0`, `low..hihg`, a
  list, a map, a slice, the body of a lambda. W035 says nothing of the names that
  a match has: `match_count` past a `merge()` or a `join()`, `` `Order.id` `` in
  the `.where()` of a join.
- `a_x`, for a step `a` that takes the events a function emits, is warned about
  (W055) as `a.x` is where the function gives no `x`: an event of that type may
  come from outside with it.
- A stream may have the name of a declared event, and what reads that name gets
  its results and the events of the type: W034 and W035, the key of an `.on()`
  included, name what neither gives, and say nothing of what either does.
- `_count_b` and the names like it, which read nothing, are warned about (W055)
  where an event read there comes from outside, with the call to write,
  `count(b)`.
- The key of a pattern may be named `match_count`, `match_rate` or
  `match_duration_ms`: the match then has the key under that name, of any kind.
- A function over what an aggregate gives, `.aggregate(x: round(avg(v), 1))`, is
  refused (E070) with the operator that computes it:
  `.aggregate(avg_v: avg(v)).emit(x: round(avg_v, 1))`.
- The hint for a field of a match names the step that is known to hold it,
  `m.b_x` for the step `b` of the match that the step `m` takes, or the stream
  that is to give it, where a step takes the results of one. What a hint writes
  in the operator of a stream is what that one can read: `x: b.x` where it gets
  a match, and first `x: x` in the stream before it where that one drops the
  field. A field that has no plain name is given one: `` c_ip: `c-ip` ``.

### Changed (breaking): `.forecast()` is refused until it is rewritten

`varpulis check`, `varpulis simulate` and every load refuse `.forecast()` at
its line (E090), whatever its arguments. To be warned before a pattern ends,
write a stream on its first steps: this one warns before the transfer of
`Login as l -> PasswordChange as p -> Transfer as t`.

```vpl
stream Warning = Login as l
    -> PasswordChange where user_id == l.user_id as p
    .within(30m)
    .emit(user_id: l.user_id)
```

Varpulis 0.11.0 and older load it. A forecast there counts the types of the
events and not the conditions of the steps: do not act on one.

A user of the crates changes this: the crate `varpulis-pst` is gone, and with
it `varpulis_runtime::pst`, `ast::ForecastSpec` and
`validate::builtins::FORECAST_BUILTIN_VARS` of `varpulis-core`, and
`RunSnapshot` and `SaseEngine::active_run_snapshots` of `varpulis-sase`.
`ast::StreamOp::Forecast` and `plan::LogicalOp::Forecast` hold no arguments.

### Removed (breaking): the columnar path, and what nothing calls

No result changes. A user of the crates changes this:

- `varpulis-runtime` has no `arrow` feature and no feature on by default: an
  aggregate reads the events of its window. Gone with it: `arrow_bridge`,
  `columnar` (`ColumnarBuffer`, `Column`, `ColumnarAccess`,
  `ColumnarCheckpoint`), `flush_columnar` of the windows,
  `Aggregator::apply_columnar` and `apply_arrow`, the two methods of the same
  names of `AggregateFunc`, and `apply_row` and `apply_columnar` of
  `AggregatorState` and `PartitionedAggregatorState`, whose call is `apply`.
- The `wasm` feature of `varpulis-runtime` is gone: a build for
  `wasm32-unknown-unknown` names no feature.
- Gone from `varpulis-runtime`: `TemperatureReading`, `HumidityReading` and
  `HVACStatus`, `PartitionedSessionWindow::check_expired` (`close_through`),
  `SessionWindow::advance_watermark` and `close_past` (`close_through`),
  `graph_to_vpl`, `compile_agg_expr_with_udfs`, `EventFile` and
  `EventFileParser::parse_file`, `engine::physical_plan`, and
  `Engine::event_counters` (`Engine::metrics`), `is_stateless`,
  `is_trace_enabled` and `physical_plan_summary`, `evaluator::EvalContext`
  and `eval_expr_ctx` (`eval_expr_with_functions`).
- Gone from `varpulis-core`: the modules `security` and `pagination`,
  `event_time::is_output_form`, `into_output`, `into_output_event`,
  `output_copy` and `output_batch` (`as_output` stays),
  `validate::RichDiagnostic`, `validate::builtins::FORECAST_PARAMS` and
  `ENRICH_PARAMS`, `limits::MAX_EVENT_PAYLOAD_BYTES` and
  `Value::to_partition_key`.
- Gone from the other crates: `Run::absence_sees`, `with_partition` and
  `with_deadline`, `NegationConstraint::is_violated_by`,
  `AndBranch::accepts_type`, `Timestamp::as_nanos_since_epoch`,
  `EventTypeIndex::get_candidate_states`, `KleeneCapture::get_combination_captured`
  (`varpulis-sase`); `remove_indent_markers` (`varpulis-parser`); `simd_sum`,
  `simd_avg`, `simd_min`, `simd_max`, `extract_field_f64` and
  `extract_field_f64_filtered`, and with them the dependency on
  `varpulis-core` (`varpulis-simd`); `get_node_from_ref`,
  `try_get_node_from_ref` and `try_get_node` (`varpulis-zdd`).

### Removed: the comparisons with other engines

`docs/comparisons/` is gone. Its pages compared other products with a platform
this repository no longer holds
([ADR-008](docs/adr/008-engine-only-platform-retired.md)). So are the
comparison tables of `docs/spec/overview.md`, and the suites that timed another
engine beside this one: `benchmarks/{arroyo,eventflux,flink,proton}-comparison`
and the bench `eventflux_comparison` of `varpulis-runtime`.

### Changed (breaking): a declaration loop keeps its body, and what bounds a parse is counted

- A declaration loop (`for i in 0..3:` at the top level) copies its body
  less the indentation of the body's first line of code, and keeps
  everything after it. Each line of code in the body begins with that
  indentation, tab for tab and space for space; one that does not is
  refused, and the error gives the line, the loop and the indentation to
  write. A line that begins inside a string or a `/* */` comment is copied
  whole, a comment on a line of its own may be indented in any way and does
  not end the body, and a string or a comment that starts in the body and
  has no end is refused.
- The variable of a loop is a name, and its range counts up. A range that
  ends before it starts, such as `3..2` or `3..=2`, is refused, as are a
  `..=` up to the largest integer and a bound that is not a 64-bit integer.
  `3..3` holds no value: the loop writes nothing.
- A loop takes at most 10 000 values, loops nest at most 9 levels deep, and
  the loops of a program write at most 1 500 000 bytes in all, counted as
  docs/language/syntax.md says under "Declaration loops". A loop past a
  bound is refused at its line.
- A `for` line inside a string or a comment is not a loop. A comment on the
  same line may follow the colon of a loop, and one may stand before the
  `for`. Any other `for` at the top level is refused, and the error gives the
  form of a declaration loop.
- Code after a `/* */` comment goes on with the line where the comment
  begins, whether the comment takes one line or several. When the comment
  begins that line, the code is indented as the comment is: a comment before
  some code changes nothing to the block that code is in. The indentation of
  a line that starts with `(`, `[` or `-` after a comment is read in the same
  way. The line that opens a block is one line, from its keyword to its
  colon.
- A line that begins inside a string opens and closes no block, whatever its
  indentation. The value of a string that runs over several lines is what is
  written between its quotes, the blanks at both ends of each line included,
  with a line feed between two lines.
- The blanks at the end of a line of code, a no-break space or any other,
  are dropped wherever the line begins, and the span of a block ends before
  them.
- The parser reads each level of a type, of an index and of a slice once. A
  slice that starts with another expression than an arithmetic one, such as
  `x[a < b:c]`, is refused with what to write.
- An integer literal that does not fit where it stands is refused, and the
  error gives the integers that do: a core of a `context`, the count of
  `.any()`, the `batch_size`, `device` and `device_id` of a `.score()`, a
  value in a `config` block or among a connector's parameters.
- A parse is bounded by counts (nesting, rule calls, the bytes the loops
  write), so a program gets the same answer however busy the machine is.
  `parse` waits 60 s for the parser, a net for a machine that cannot run it,
  and then says that the parse did not end; it gives the answer as soon as
  there is one. A panic inside the parser is reported as an internal error,
  with its message.

A program that is refused writes instead: each line of the body with the
indentation of its first, then more if it needs it; a name for the
variable; a range that counts up; loops that write less, in several
programs if need be; an integer the error's range holds.

### Removed (breaking): the asynchronous engine

`varpulis-runtime` has one engine, the synchronous one that `varpulis-engine`,
the `varpulis` command and the browser build run (ADR-008, #375). A host of
`varpulis-engine` changes nothing, unless it names `EngineError::Fenced`, a
variant that is gone. A user of the other crates changes this:

- `Engine::new_sync()` builds an engine, in place of `Engine::new`,
  `new_shared`, `new_with_optional_output`, `new_benchmark` and `builder`. It
  has no output channel: `process_batch_sync_collect` returns what a batch
  emits, and `take_collected_outputs` what the other calls emit.
- `process_batch_sync` takes the events, in place of `process`,
  `process_batch`, `process_shared` and `process_batch_shared`.
  `flush_watermark_sync`, `flush_final_watermark_sync` and
  `flush_end_of_input_sync` take the place of the same calls without `_sync`.
- `Engine::load` and `Engine::load_with_source` refuse what `Program`
  refuses, with the same codes: an `import` (E100), a `context` (E101), a
  `timer()` that cannot fire as written (E102), an `.enrich()` (E103) and an
  `.alert(webhook: ...)` (E104). `Engine::error_beside` says what else is
  wrong with a program that holds one of these.
- An idle grace closes the windows of an input that goes quiet
  (`set_idle_grace`, then `tick_sync_at` from the host's own loop), in place
  of `flush_expired_sessions` and `advance_external_watermark`.
- An engine runs one program: once it has begun to register one,
  `Engine::load` and `Engine::load_with_source` refuse any other. A changed
  program goes into a new engine, in place of `reload`. The state of an
  unchanged one goes on through `create_checkpoint` and `restore_checkpoint`.
- The host stores a checkpoint's bytes, which `codec::serialize` writes and
  `codec::deserialize` reads: `StateStore`, its implementations, `Checkpoint`,
  `CheckpointManager` and encryption at rest are gone. `StoreError` has two
  variants, `SerializationError` and `IncompatibleVersion`.
- The host opens the connections: it reads what `.from()` and `.to()` name
  from `source_bindings` and `sink_bindings`, feeds the events, sends what
  comes out, and does the lookups and the webhooks. There is no connector, no
  sink and no dead-letter queue in the crates.
- Gone with them: contexts, tenants, the worker pool, backpressure, the
  Prometheus metrics, `health`, `simulator`, `stream`, `timer`, `testing` and
  `EventFilePlayer`.
- So are the pause of the sources (`Engine::pause_sources`,
  `resume_sources`), the fence of a cluster and `ReloadReport`.
- The features `async-runtime`, `persistence`, `s3-state`,
  `checkpoint-compression` and `encryption` are gone, and five crates are no
  longer published: `varpulis-connector-api`, `varpulis-connector-http`, `varpulis-connectors`,
  `varpulis-enrichment` and `varpulis-dead-letter`.

The entries below that speak of a context, a tenant, a reload, a sink, the
key of an `.enrich()` or a sweep of the wall clock are about parts that went
with it.

### Changed (breaking): a host gets an output for each `.to()`, with its topic

A stream gives its host each event a `.to()` takes, as it is where that
`.to()` stands, with the connector and the topic it goes to
([Output Routing](docs/language/syntax.md#output-routing)).

- An event a `.to()` takes goes on to the operators after it, and each
  `.to()` of a stream gives an `Emit` of its own: an event that two of them
  take is two, in the order written. What comes out of the operators after
  the last `.to()` (`.to(Bus).where(x > 5)`) is a result of the stream, with
  `sink: None`, as the results of a stream without a `.to()` are. A stream
  with one `.to()`, at its end, gives each result once, by it.
- `Emit::sink` holds the topic of its event: the one the `.to()` names, or
  computes for it (`topic: region`, `topic: "events-" + region`, and
  `dynamic_topic` is true), else the one its connector declares.
- An event whose computed topic has no value gives no `Emit` by that `.to()`:
  `topic: region` on an event without `region`, or where `region` holds null,
  or `topic: "events-" + region` where `region` is missing or is not a
  string. It counts in a counter of its own, `outputs_without_topic` of
  `LossCounters`: an output that goes nowhere. A host that reports its
  counters by name adds it.
- A topic that no event could have is refused at load (E061), in a
  `connector`, a `.from()` and a `.to()`: null, a duration, a list, a map, and
  in a concatenation a part of the program that is not a string
  (`"shard-" + N` where `N` is a constant of 3: write `const N = "3"`). So
  is, in any parameter of the three, a null, a timestamp or a range, written
  there or held by a constant, and the name of a `var`: write the value as a
  string.
- A topic that reads a name the event does not hold where the `.to()` stands
  is refused at load (E055): `topic: region` after `.emit(n: n)`. Give the
  field in that `.emit()`.
- A concatenation joins no field declared `int`, `float` or `bool`, or as a
  list, a tuple or a map, and no `timestamp`, which is an integer:
  `topic: "shard-" + shard` with `shard: int` is refused at load (E061). Name
  the text before the `.to()`, `.emit(shard_text: to_string(shard))`, and join
  that name.
- The `topic:` of a `connector` is that of its `.from()`s and of its `.to()`s
  that name none, in `SourceBinding::topic_override` and in
  `SinkBinding::topic`, and strings joined by `+` (`topic: "in." + "eu"`)
  name a topic there as one string does. A host that picks a topic when a
  binding has none picks it for fewer of them. No program that Vejas ships
  declares a topic on a connector.
- `Program::connectors()` gives each `connector` the program declares, in the
  order written: its name, its type, and its parameters with their values.
  They can hold a credential, so a host does not log them.
- `SinkBinding::extra_params` gives the other parameters of the `.to()`
  (`qos: 1`), as `SourceBinding::extra_params` gives those of a `.from()`, in
  an `Arc` that every `Emit` of that `.to()` shares, and `SinkBinding` is
  `#[non_exhaustive]`. Both give a duration or a list as the program writes
  it (`linger: 5s` is `"5s"`).
- `{program:?}` writes each source and each sink of a `Program` with its
  connector and its topic, and no other parameter.
- `Program::sinks()` and `Engine::sink_bindings()` list every `.to()` in the
  order the program writes them.
- `process_batch_sync_collect` and `take_collected_outputs` of
  `varpulis-runtime`'s `Engine` give the same events, without the `.to()`
  each goes by.
- The parameters of a `connector`, of a `.from()` and of a `.to()` read a
  top-level constant (`url: API_URL`).
- `varpulis simulate` prints a line for each output. An output of the browser
  build names the `connector` and the `topic` it goes to, and the playground
  shows them in a column.

### Changed (breaking): what a program writes has an effect, or it is refused

`varpulis check`, `varpulis simulate` and every load refuse what does nothing
on any event, with its line and what to write instead.

- A condition, or an operand of `and` or `or`, that is neither true nor false
  (E060): write `status in ["failed", "denied"]` for
  `status == "failed" or "denied"`, `coalesce(user, "unknown")` for
  `user or "unknown"`, `.where(len(tags) > 0)` for `.where(len(tags))`,
  `x > 5 or x is null` for `x > 5 or null`. A field loads, and so does what a
  function of the program gives. See
  [What a condition is](docs/language/syntax.md#what-a-condition-is).
- An operation on two values it does not take (E062): write
  `b.timestamp - a.timestamp <= 5000` for `<= 5s`, a difference of two times
  being a number of milliseconds; `x > 1 and y > 2` for `(x > 1) & (y > 2)`;
  `sum(if x > 7 then 1 else 0)` for `sum(x > 7)`. So is a comparison of two
  values that are never of one kind, which says the same of every event: for
  `n: count()`, `n == "none"` is true on none and `n != "none"` on each, and
  `n in ["1", "2"]` looks for a number among strings. So is a `for` over a
  string or a duration, which runs no pass.
- A statement of a function that does nothing (E019): a call or an operation
  before the last statement whose value nothing reads, for which a list or a
  map is kept by `out := push(out, a)` and not by `out.push(a)`; one that stands
  after a `return`, a `break` or a `continue` in its block; a `stream`, an
  `event` or another declaration in a body; a `break` or a `continue` in no
  loop. So is the call of a function that emits, anywhere but in a
  `.process()`, which alone gives what a function emits.
- One name for two things (E018): two `let`, `const` or `var` of one name at
  the top level, unless they are the same line twice; a field that an `event`
  declares twice, with two types; two parameters of a function or of a lambda,
  unless they start with `_`; the name of a constant, read where the event has a
  result of that name, unless that is the constant itself (`limit: limit`,
  `limit: last(limit)`); and a key, `.partition_by(user)` or
  `partition by user`, that has the name of a constant. Rename one of the two.
- A key given twice in a map (E049), and an argument given twice in a
  `connector`, a `.from()`, a `.to()`, a `.log()` or an `.alert()` (E080).
- `True`, `False`, `None` or `NULL` read as a field that no event declares
  (E055): write `true`, `false` and `null`.
- A pattern that ends with `NOT B` and has no `within` (E045): an absence is
  known once a time has passed.
- A count window that slides by more than its size, and a time window whose
  slide puts each event in more than 100,000 windows (E013).

`varpulis check` warns about what is right in some programs:

- a sequence or a pattern with no `within` (W045), but for one under
  `.strict()` and for a trend: it keeps each start that nothing completes, up
  to as many as the engine holds;
- an alias that a later step takes again (W036), after which `a.x` reads the
  event of the later one, and the alias `match`, which starts the names of the
  match's own numbers (W047);
- `not` of a number or a string (W060), which is true on the events without
  it. A field alone as a condition (W061) is no longer warned about where its
  event declares it `bool`;
- a `var` of the program read in a function, and a field that `event T`
  declares and an `.emit as T(...)` of the program leaves out (W055);
- a `.partition_by()` in a stream with no window, no aggregate and no sequence
  (W002), and a `config` block (W106).

### Changed (breaking): a constant is its value, wherever a program reads it

The value of a top-level `let` or `const` is made of literals, of other
constants, above it or below, and of operators: `BASE * 2`, `PORTS[0]`,
`LIMITS["low"]`, `if STRICT then 5 else 50`, `PREFIX + ".exe"`. It is worked out
when the program is read, and it is what the name says in a stream, a pattern, a
function, another declaration and the parameters of a connector. See
[Constants](docs/language/syntax.md#constants).

- `.select(user, LIMIT)` gives the constant under its name, unless an event of
  the program declares a field `LIMIT` or what the stream reads there gives one,
  and `{LIMIT}` or `{LIMITS.high}` in the text of an `.alert()` is its value.
- An entry of a constant is its value too, `LIMITS.high` or `PORTS[0]`. One that
  the constant does not hold, `LIMITS.hihg`, is refused where a stream or a
  pattern reads it (E062), with the entries it has; not where a `??`,
  `coalesce()`, `is null`, an `or` or a branch of an `if` answers for a missing
  value.
- A parameter of a `connector`, of a `.from()` and of a `.to()` is worked out as
  a constant is: `port: BASE + 1`, `max_len: 2 * SIZE`, `url: HOSTS["eu"]`. A `+`
  adds two numbers or two durations, and joins a text to a number, a boolean, a
  duration or another text; in a topic, it joins strings alone. A list or a map
  beside one is refused (E061).
- Two integers divide as integers wherever a value is worked out when the
  program loads: `.window(3 / 2 * 2)` is a window of 2 events, `3 / 2 * 1h` is
  `1h`, and no duration goes below zero on the way. `percentile(x, 95 / 100)`,
  whose quantile would be 0, is refused (E081): write `95 / 100.0`.
- `varpulis check` warns about such a division that leaves a fraction out of a
  duration or of a count of events (W063): `.window(3 / 2 * 10s)` is a window of
  10 seconds, and `3 / 2.0 * 10s` one of 15.
- A constant that is computed, `let limit = to_int("5")`, or that reads a `var`,
  itself or a name that nothing declares, has no value to give. Where a stream,
  a pattern, a function, a connector or an operator reads it, it is refused at
  its declaration (E055): write its value there, or the expression where it is
  read. One whose expression has no value, `[1, 2][5]`, or `0..1.0e19`, past the
  integers, is refused too (E062). A `const` that nothing reads may be computed.
- A top-level `let`, `var` or `:=` that is computed and reads a name whose value
  comes further down is refused (E061): write what it reads above it.
- A constant that is of another type than the one it is declared with,
  `const PORT: int = "1024"` or `const N: int = 2.5`, is refused (E018). `5` may
  be a `float` and `5.0` an `int`, and a text may be a time or a duration.
- An `event` that extends a `type`, or a name that no `event` declares, has no
  field of it, and is refused (E021).
- A pattern made of constants, `regex_match(s, PREFIX + "[0-9]+")`, is judged
  when the program loads, as one that is written whole (E052).
- `varpulis check` warns about a stream that reads a constant over an `event`
  that declares a field of its name (W018): it reads the constant. And about a
  name that nothing declares, written without quotes in a parameter of a
  `connector` or of a `.from()` (W082): it is its own text, `host: localhost`,
  for which the program can write `host: "localhost"`.
- It warns about a `:=` in the body of a function on a name declared with `let`
  or `const`, or that nothing there declares (W040): declare it `var`. And about
  the type of a `stream T: Stream<Trade> = ...` that none of its events has
  (W019): nothing reads it.

### Added: ranges, `??` and every expression where a condition is written

- `..` and `..=` bind tighter than `in` and the comparisons, and looser than `+`:
  `port in 1..1024`, `n in LOW..LOW + 10`. What is looked up in a range is
  compared with its two ends, however far apart they are: a whole number between
  them is in it, `2500.0` as `2500`.
- `varpulis check` warns about a float looked up in a range, and about a bound
  written with a fraction (W062): 2500.5 is no integer of `1000..5000`. Write
  `amount >= 1000 and amount < 5000`. And about a range among the values of a
  list, `port in [22, 8000..8080]`: write `port == 22 or port in 8000..8080`.
- A range compared with a value that is no list, `port == 8000..8080` for a field
  declared `int`, is refused (E062), and where nothing says what the value is,
  warned about (W062): write `port in 8000..8080`.
- `a ?? b` is `a`, or `b` when `a` is null or has no value, and `a ?? b ?? c` the
  first of the three that has one, as `coalesce(a, b, c)` is. It binds tighter
  than a range, a comparison, `not`, `and` and `or`:
  `amount > LIMITS[country] ?? 1000`. Beside an operator that computes it takes
  parentheses, `(used + free) ?? 0` or `used + (free ?? 0)`.
- The `where` of a step and of a source takes the expressions that a `.where()`
  takes, without parentheses: `-> B where port in [22, 23] as b`,
  `s[0:4] == "root"`, `~flags & 1 == 1`. A call that has the name of an operator,
  `xs.map(...)` or `log(...)`, keeps its parentheses there.
- After the last step of a sequence, a `.where()` with a range, a `??`, a map or
  an entry of a constant decides which event completes the run, as one with two
  comparisons does: `.where(t.user == l.user and t.amount in 1000..5000)`,
  `t.amount > LIMITS[t.country] ?? 1000`.
- A field of an `event` or of a `type` may be named between backticks,
  `` `cs-uri-stem`: str ``.
- A line that starts with `and`, `or`, `in` or `is` after the last line of a block
  is refused with what to do: the statement it would go on with has ended.
- A byte order mark at the start of a program is a blank: the columns of the
  first line do not count it.
- The text of a duration is whole: `90s` is written `90s` by `.print()`, by a
  `.log()`, in the text of an `.alert()` and in that of a list or a map
  (`to_string([90s, 1500ms])`, `.join(",")`), as `to_string(90s)` writes it.

### Added: joins run in `Program`

- A join loads and runs in `Program`, and with it in `varpulis check` and
  `simulate`, a Vejas detect unit and the browser build: its results, its
  snapshots, its clocks and the end of the input as documented in
  [the joins reference](docs/reference/joins.md). The editor offers one, and
  its hovers show it.
- `Order.timestamp` on a match reads the time of the event that the source
  `Order` gave it, in the join's `.where()`, `.select()` and `.emit()`, and in
  the streams below a join that has neither of the last two. A side with no
  event has no time: `Payment.timestamp is null` holds.
- `.watermark(out_of_order: d)` and `.allowed_lateness(d)` on a join say how
  far out of order its events can come and still match, whatever its sources
  are: the join reads their clocks `d` behind, the two added up. The windows
  below wait `d` longer with the first and do not with the second.
- A match that holds an event with no usable time carries
  `@time_unreadable: true`, as a sequence's match does.
- The events of a match are all within the join's window of one another. In a
  join of three sources or more, each source gives the event it took last,
  and when those are too far apart the join takes the latest ones that fit
  together. The order of the names in `join(...)` changes nothing.
- `timestamp` in an `.on()` is the time of the event, in milliseconds:
  `.on(Order.timestamp == Payment.timestamp)` matches two events of one
  instant, however each writes it.
- A join holds at most 1,000 events of a key for each of its sources. Each
  event it lets go of there, while a match could still take it, counts in
  `join_events_evicted`, a new count of `LossCounters`: `Program::losses`
  gives it, and `simulate` reports it.
- A key in an `.on()` that the declared type of its source does not have gets
  a warning (W035), as one in a `.partition_by()` does.
- `Order.timestamp` in a join, and `a.timestamp` in a sequence, are no longer
  told undeclared (W034) when the type declares its fields.
- `examples/hvac_demo.vpl` and `examples/financial_markets.vpl` come with
  their events and the results these give.

### Changed (breaking): an outer join has two sources

- A `left_join`, a `right_join` or a `full_join` of three sources or more is
  refused at load (E016). Join the third to the result of the first two:
  `stream Paid = left_join(Order, Payment)...`, then
  `stream Shipped = left_join(Paid, Shipment)...`. Each part then comes out
  when it arrives, the shipment of an order nobody has paid included. An
  inner join takes any number of sources.

### Changed (breaking): a join reads a source with no operator by its type

- A stream with no operator, `stream Paid = Payment`, gives a join the events
  it reads as they come, whether it is declared above the join or below it:
  moving it in the program changes neither the join's results nor when they
  come. `Paid.event_type` is `Payment` in both places. So does a stream that
  reads such a stream, `stream Recent = Paid`, however long the chain.
- Two sources that read one event type with no operator, `join(Payment, Paid)`
  or `join(Paid, Recent)`, are refused at load (E016) wherever they are
  declared. To correlate two events of one type, write a sequence:
  `Payment as a -> Payment as b .where(a.id == b.id).within(10m)`.
- A `.watermark()` or an `.allowed_lateness()` on any stream of that chain is
  refused (E024), since the join would not apply it: write it on the join.
- A key in an `.on()` that the declared type of its source does not have gets
  its warning (W035) wherever that source is declared.

### Changed (breaking): `alias.field` reads the field of `alias` alone

- `Payment.paid` no longer reads a field named `Payment_paid` that an event
  carries. A program that means that field names it: `Payment_paid`. The
  steps of a sequence are read as they were, `a.x` after the last step and in
  the streams below included.
- In a sequence, an alias that has taken no event has no value, whatever the
  event at hand carries: in a `.not()` that judges an event before the step
  it reads, and after the other alternative of an `or`. In `.not(Refund where
  lower(payment_id) == lower(payment.id))`, a refund that comes before the
  payment is compared with none. A program that means an object `payment` of
  the refund gives the step another alias.
- A match of a join carries an object named as a source under the source that
  carries it alone: an order's object `Payment` is `Order.Payment`, and
  `Payment.amount` is the amount of a payment. So it is for `@timestamp`,
  `Order.@timestamp`: a match read back keeps its own time. A program that
  reads one of them by its bare name writes the source before it.
- Of a sequence's match that a join reads as it is, the fields of a step that
  has the name of another source of the join are read as
  `Paid.payment_amount`, and not as `payment.amount`.
- A stream that reads a sequence has one name in a join, its own, whichever
  way the sequence is written: for `stream Paid = Order as o -> Payment as
  p`, `Paid.id` and not `Order.id`.
- `meta.site` in a trend's condition, `all Reading where meta.site ==
  first.meta.site`, reads the `site` of the object `meta`, and not a field
  `meta_site`.
- A function called on the match of a sequence reads what an operator reads
  there: `b.timestamp`, `b.event_type`, `sum(b.v)` and `collect(b)` in its
  body have the values they have in the `.emit()` that calls it.

### Changed (breaking): `varpulis simulate` reads and reports as a host does

`varpulis simulate` gives what a host gives with the same program and the
same events, gives the same bytes on every run, and says what the run
lost. The [command reference](docs/reference/cli-reference.md) describes
what it prints and the files it reads.

- One reader for JSON. A JSON line is read by the decoder that reads a
  host's payloads (`varpulis_core::decode::EventDecoder`): one flat object,
  whose `event_type` names the type and whose other fields, `data`, `type`
  and `@timestamp` included, are fields of the event with the values they
  have. A number in a string is a string. A line without an `event_type`
  takes its type from its `type`, if that is a text, or from the `EventID`
  (a number, or a string that holds one) and the `Channel` of a Windows
  event; a line that names no type is an error.
- A line `Type { field: value, ... }` is read from its first character to
  its last: a type of letters, digits, `_` and `.`, fields with their names
  between braces, then a comment or nothing. A value in quotes is read as a
  program reads the same string, a field name loses its quotes or its
  backticks, and a byte order mark at the start of the file is skipped.
  Anything else is an error that gives its line, and no event is fed.
- A file has a clock: the time of its last line that has one, 0 at its
  start. An event is at the `@` time in front of it, else at the clock once
  the file has a `BATCH`, else at the time its fields give, in either form,
  else at the clock. The wall clock gives none.
- Standard output holds one JSON object per emit and nothing else. Standard
  error has the lines of `.print()`, `.log()` and `.alert(message: ...)`,
  the engine's warnings, and at the end a line for each loss counter that
  is not zero. An event is one line of `.print()`, `.log()` or `.alert()`: a
  line break or another control character in a text is written as its
  escape, `\n` or `\u{1b}`.
- `varpulis check` and `varpulis simulate` create no file and read no
  credentials profile: the engine leaves a connector's `profile:` to its
  host.
- `.log()` and `.alert(message: ...)` go to the `tracing` target
  `varpulis_runtime::program` (`PROGRAM_LOG_TARGET`), with the message as
  the event's message and the stream and the data as fields. The warnings
  of the validator that a load logs have the target
  `varpulis_runtime::validator` (`VALIDATOR_LOG_TARGET`).

What a file or a program writes:

- `{"event_type": "Trade", "price": 150.25}`, the fields beside the type.
  Under `data`, they are read as `data.price`;
- `to_int(port) == 445` where the data holds the number in a string;
- `Reading { id: 1, v: 2 }`, a name for each field, and nothing but a
  comment after the brace;
- quotes around a text that holds a quote, a comma, a bracket without its
  pair, or a `:` and a space: `'27", curved'`. A comma between brackets of
  the text's own needs none: `f(a, b)`;
- one backslash for one, in quotes as well: `"C:\Windows\cmd.exe"`.

### Changed (breaking): `timestamp` comes before `ts`, and an integer past 64 bits is its digits

- An event's time comes from the first of `@timestamp`, `timestamp`, `ts`,
  `UtcTime` and `TimeCreated` that holds one in an accepted form. An output
  carries its time under `timestamp`, so one with a `ts` of its own is read
  back at its time. A payload that has both and means its `ts` gives that
  time under `@timestamp`, or leaves `timestamp` out.
- An integer that no signed 64-bit integer holds is read as its digits, a
  string, in JSON and in an event file: two ids that differ stay two ids. A
  rule compares it with a string (`id == "18446744073709551615"`), and
  `to_float(id)` gives the nearest float. See
  [Primitive types](docs/language/types.md#primitive-types).

### Added: a count of the inputs cut to their limits

- `LossCounters::inputs_cut`, which `Program::losses`, `varpulis simulate`
  and the playground show, counts the JSON events that hold more than an
  event can: 1,024 fields, in the event and in each object in it, 262,144
  bytes in a text, 10,000 elements in a list, 32 levels. The event comes in
  without the rest, which is what comes last in the payload, and counts
  once, whatever was left out of it. The log says what was, and the type of
  the event, for the first such event, the second, the fourth, and so on.
- `EventDecoder::inputs_cut` gives the count of one decoder, and
  `StreamingEventReader::inputs_cut` that of one event file. See
  [What one JSON event may hold](docs/language/types.md#what-one-json-event-may-hold).
- `EventDecoder::decode_typed_by` decodes for an input that has no type to
  give: a function names the type of an event without an `event_type`, from
  its other fields.

### Changed (breaking): a stream that closes on the clock reads no count window whose events go on

- A stream that closes on the clock, a time window or a pattern that time
  completes, reads no count window of more than one event whose events go
  on (no `.aggregate()` after it), sliding or not, by key or not, through
  any chain of streams: the program is refused when it loads (E017), by
  `varpulis check` and by the engine, as for a session window whose events
  go on. A count window passes each event it holds on at its own time when
  it gives a result, and a window that does not fill, or a key that gets no
  more events, holds its events for as long as the input goes on, so
  nothing bounds how far before the clock they lie. A count window of one
  event gives each event on as it comes and holds none: any stream reads
  it. The message names the reader, the count window and its stream.
- To write instead: an `.aggregate()` after the count window, whose results
  each carry the time of the event that filled the window; or, in place of
  the stream that closes on the clock, a stream that reads the count window
  itself and does not close on the clock: a join, a pattern that time does
  not complete, a count window or a stream that only emits, each of which
  takes its events in the order they arrive. The check follows the chain
  through those, so a stream that closes on the clock below one of them is
  refused too.
- A count window of one event (`.window(1)`, sliding or by key) gives each
  event on as it comes, so a stream below one closes, within each call, as
  it does with that window taken out, in time order with the streams above
  the window. Each stream's results, their order and the losses do not
  change; the order of the results of different streams within one call
  does, and so does what a snapshot taken between two calls holds.
- `varpulis_core::validate::session_reads::unbounded_reads` gives each read
  E017 refuses, of a session window or a count window, as an
  `UnboundedRead` (the reader, the window's stream and the window) whose
  `message()` is the error's; `Unbounded`, the kind of window, is
  non-exhaustive. `session_reads` and `session_read_message` give the
  session windows' reads alone.

### Changed (breaking): what is read at load is honoured as written or refused

Each of these loaded, and ran otherwise than written: a default stood in
for the value, the last of two operators won, or the operator was dropped.
`Program::compile`, `varpulis simulate` and the WASM build now refuse them
at load, with the line, the construct as written and what is accepted.

- A duration argument that is not a duration literal, a `const` that holds
  one, or arithmetic on them (`2 * W`, `const W = 2 * 5s`): `.within(5)` (was five minutes),
  `.within(w)` with `var w` (five minutes), `.watermark(out_of_order: 3)`
  (zero), `.allowed_lateness(2)` (zero), `.window(2.5)` (five minutes),
  `.window(5s, sliding: 2)` (a one-minute slide), `.window(session: 5)`
  (a five-minute gap), `timer(5)` (one second), a pattern's `within 5`
  (did not parse). E061, E102 for a timer. `.within(2 * 5s)`,
  `.window(2s + 3s)` and a `const` in a pattern's `within`, a timer's period
  or `.watermark(out_of_order: ...)` are now read as written (a `const` in
  `.watermark()` was zero). A `const` that holds arithmetic on durations or
  numbers (`const W = 2 * 5s`, `const Q = 95 / 100.0`) is that value
  wherever it is read; it was not substituted, and `.within(W)` ran with a
  default.
- A window of zero length (it closed on every event), a slide or session
  gap of zero, and a count window whose slide is not a count
  (`.window(2, sliding: 1s)`, was a slide of one event). E013.
- An argument the operator does not read: `.window(5s, policy: ...)` (was a
  one-minute slide), `timer(10s, delay: 25s)` (`delay:` was dropped; it is
  a parse error now), a named argument in an aggregate, `sum(field: x)`
  (was 0), and one `.watermark()` argument given twice. E080.
- An operator written twice on one stream where one is read: two
  `.within()`, two `.partition_by()`, two `.watermark()`, two
  `.allowed_lateness()`, two selection modes (`.strict().stam()`) or two
  emission modes. The last one won. E015. The repository's examples that
  wrote a `.within()` after each step now write one, the one that ran. A
  `.partition_by()` on a stream that reads a pattern with its own
  `partition by` is refused too, unless it names the same key: the
  pattern's key replaced the stream's.
- An operator with no meaning where it is written: `.not(B)` on a stream
  with no sequence (it emitted the B events as the stream's own), a
  selection or emission mode on a stream with no sequence (dropped), the
  `.within()` of a step inside `sequence(...)` (never read), and a
  `.within()` on a stream that reads a named pattern (the pattern's bound
  ran). E020.
- An operator that acts on events written before a `->`: `A.emit(k: k) ->
  B` emitted events with no fields; `.print()` and `.log()` printed the
  match. E022.
- A `.where()` written after a step and before the next `->` now filters
  that step, as `A where x > 5 -> B` and `-> B where x > 5 as b` do, an
  `all` first step's included. It was applied to the match, which holds no
  such fields, and never passed. It reads the step's own fields and the
  aliases of the steps before it, as the step's own `where` does: one
  that reads the step's own alias or a later one is refused (E022), with
  where to write it, in a later step's `where` or in a `.where()` after
  the last step. Main applied `A as a .where(b.x > 5) -> B as b` to the
  match and it passed; it is refused now: write `-> B where x > 5 as b`,
  which says the same.
- Everything `varpulis check` refused and the load ran: the load now runs
  the validator and refuses what it refuses, with the same message (an
  unknown function, `now()` included, had no value). So do the engine's
  own entry points: `Engine::load`, `Engine::reload`, a tenant's deploy,
  reload and restore, each context's engine and `vpl_test`. A tenant
  snapshot that holds such a program restores without that pipeline, logs
  why, and keeps its snapshot, which the tenant's next persist writes
  back: an operator can fix and redeploy it, then remove it with
  `Tenant::remove_pipeline` (`Tenant::refused_pipelines` lists them). Run
  `varpulis check` on each program before upgrading: what it refuses no
  longer loads. Through `Engine::load` this closes `.distinct()`,
  `.limit()` and `.first()`, which `check` refuses as not implemented
  (E090) and the engine ran; an undeclared connector in `.to()` (E030) or
  an unknown connector type (E008), which loaded with a warning and sent
  nothing; and `.watermark()` parameters other than `out_of_order` (E080).
  An aggregate function registered from Rust (`register_aggregate_udf`) is
  known to the validator of the engine it is registered on, and a reload
  keeps it. A scalar one (`register_scalar_udf`) is refused as unknown
  (E050): no expression called it, so it had no value.
- A step's `where` that reads an alias it cannot have, which never passed:
  its own alias outside a closure, an alias a later step binds, or an
  event type of the stream (`A -> B where k == A.k`). E039. Any other
  `z.k` still reads the field `k` of a map field `z`, since an event
  carries fields its declaration does not list; where the step's event is
  declared without `z`, it is warned about (W034). The same holds for a
  `.not()` clause, which reads the aliases of the steps written before it
  (`.not(C where k == A.k)` never cancelled a run), and for a `.where()`
  written after a step and before the next `->`. A `.not()` reads no
  alias of the step that ends the match, which is bound only as the run
  ends: `A as a -> B as b .not(C where k == b.k)` never cancelled a run
  either. A closure as the last step, or an absence after it in a
  pattern, keeps the run open, and a `.not()` reads its alias.
- An event type read as `A.x` in an operator after the last step:
  `.where(A.x > 1)` never passed and `.emit(ax: A.x)` emitted no `ax`. The
  match carries no field of its own, so it reads a step through its
  alias. E039, in a lambda too, `xs.filter(x => x > A.v)`, here and in a
  step's `where`. In `.trend_aggregate()`, `sum_trends(Reading.value)`
  reads the `Reading` events and is accepted. Any other name there (`q.x`,
  no step is `q`) is refused too (E055, below).
- A named pattern read other than as the whole source of a stream:
  `P -> C`, `P as p`, `A -> P`, `merge(P, C)`, a pattern inside another.
  It was taken as an event type that never comes. E041. So is a sequence
  whose first step is a `merge()`, a `join()`, a timer or a connector's
  stream: `merge(A, B) -> C as c` never fired, since the sequence compiler
  dropped the `->`. Give the merge a stream of its own and start the
  sequence with it.
- Streams that read each other in a circle. An event went round until a
  depth cap of ten dropped it. E042. A stream named like the event type it
  reads, `stream Login = Login`, reads its own events and is refused: it
  emitted each output ten times. Give the stream another name.
- A stream that reads by its name a stream that emits `as T`: its events
  are `T` events now. Two streams that emit `as` one type, and a type that
  is also another stream's name: an emit is told apart by its type. E043.
  A stream that emits `as` its own name is read by that name.
- A name declared as a stream and as a pattern. On 0.11 a stream that read
  it read the stream; with patterns read wherever they are declared, it
  would read the pattern. E044. Give one of them another name.
- An aggregate argument the function does not read: one too many
  (`sum(x, 5)`, the extra was dropped), no quantile or period
  (`percentile(x)` was the median, `ema(x)` was `ema(x, 12)`), a quantile
  outside 0 to 1 (`percentile(x, 95)` was the median), a period that is
  not a whole number above zero (`ema(x, 2.5)` was `ema(x, 12)`), and
  `count(distinct(x, y))`. E080, E081.
- An operator that computes, written after `.emit()`: `.where()`,
  `.select()`, `.window()`, `.aggregate()`, `.having()`, a second `.emit()`
  and the like. The stream outputs each event `.emit()` makes, as it makes
  it, so they acted on nothing it outputs: `A .emit(p: x) .where(p == 999)`
  emitted every event, and `.emit(...) .where(...) .emit(z: p)` output the
  first emit. E023. So is `.partition_by()` after `.emit()` on a stream
  without a sequence: `.window(10s) .aggregate(n: count()) .emit(n: n)
  .partition_by(k)` counted every key together. After `.emit()` come
  `.to()`, `.print()`, `.log()` and `.alert()`, which act on the emitted
  events.
- `first(b.x)` and `last(b.x)` after the last step, where `b` is a step's
  alias, a closure's included: they had no value, so
  `.emit(f: first(b.x))` output no `f`. E046. Write `first(b).x`, which
  reads the field of the first event `b` took.
- `.trend_aggregate()`, until it is rewritten: what it computed was not
  what the trend aggregation tutorial describes. Its count ignored the
  closure's predicate, the stream's start condition and its
  `partition_by`. E090. `examples/transaction_monitoring.vpl` and
  `examples/vpl-by-example/24_trend_aggregation.vpl` say so in their
  header; the first never matched either (W035). For a count or a sum over
  one run, emit the match under `.longest()`: `count(r)`, `sum(r.x)`. The
  `varpulis simulate` example of the README and the CLI reference runs
  `examples/playground/kill-chain.vpl`. The pages that said trend
  aggregation works say it is refused, and the editor's completion and
  hover no longer offer `.trend_aggregate()`, `.distinct()` or `.limit()`.
- The engine code of `.distinct()`, `.limit()` and `.first()`, which
  `check` and the load refuse (E090), is gone: `Engine::load_unchecked`
  refuses them too. A snapshot keeps the two fields it had for them,
  empty, so the binary snapshots of earlier versions restore.
- An operation on literals that has no value, with why: past the 64-bit
  integers (`9223372036854775807 + 1` was negative, `2 ** 70` was 0), a
  division by zero, a shift by 64 places or more, a bit operator on a
  float, a duration plus a number (`5s + 1`), a duration below zero. E062.
  `-(-9223372036854775807 - 1)` made the constant folder panic in a debug
  build. The check reads operators, not calls: `pow(2, 70)` loads, and has
  no value on any event. `is` with anything but `null` on its right: E063.
- Two aliases of one sequence, or of one named pattern, one of which is
  the other followed by `_` (`a` and `a_b`): the match holds `a.b_x` and
  `a_b.x` under one name, and the one written last was read for both.
  E047.
- `all A as b` on a stream with no `->`: it ran as a plain stream, and
  `count(b)` and `b.x` had no value. E020.
- `.allowed_lateness()` on a stream that reads what another stream emits
  in a later step of its sequence or in a `.not()`, or that reads another
  stream in a step of the named pattern it reads. E024 was decided on the
  stream's source alone, so `A as a -> W as w`, with a `W` that emits,
  loaded and dropped none of what `W` sends. A step or a `.not()` of the
  stream's own sequence that names a stream which only filters an event
  type, declared above, reads that type, and the lateness applies there:
  it stays accepted, and so is now such a stream as the first step, which
  E024 refused.
- A timestamp literal that is not a time: `@2026-02-31` was 3 March,
  `@2026-13-01` December, a time past `2262-04-11T23:47:16Z` the last one
  the engine holds, and an offset `+05:30` was five hours. A parse error,
  with the literal and why, and the bounds when it is out of them. A time
  with no `Z` and no offset is UTC, as it was.
- `.enrich()`'s `timeout` and `cache_ttl` are durations read at load (E061);
  a timeout that was not a duration literal was 5 seconds, and such a
  time to live turned the cache off. A timeout of zero (E081) and an
  argument given twice (a parse error) are refused. This is for a host
  that embeds the runtime's engine: `Program` refuses `.enrich()` (E103).
- A `.log()` at the end of a step's or a source's `where`, on its line,
  glued or after a space, `-> B where v > a.v.log()` or
  `-> B where v > a.v .log()`: the condition stopped at `a.v`, and
  `.log()` became the operator that logs the stream, so the step tested
  `v > a.v` and `check` said ok. In `.where()`, the same text is the call.
  It is refused, with a hint: `log(a.v)` for the function, `.log()` on a
  line of its own for the operator.
- `if`, `then` and `else` are keywords, and no longer names. In a
  function, `if amount > 10000.0 then return true` was read as separate
  statements, the last a `return`, so the function returned true on every
  call, and `return x if x > 0 else 0` returned `x`. Both are refused,
  with a hint: a block, `if c:`, or an expression with its `then` and its
  `else`. A field named `if`, `then` or `else` is read between backticks.
  An output field can no longer be named so bare: `.emit(else: x)` is
  refused. `.emit()` now takes a name between backticks, as an expression
  reads one, so `` .emit(`else`: x) `` names the field `else` and
  `` .emit(`c-ip`: ip) `` the field `c-ip`. An aggregate, a field of an
  `event` and a map key without quotes can no longer be named `if`,
  `then` or `else`.
- A duration literal past 292 years, `106752d`. It had a value, while
  `106752d + 0s` was refused for having none (E062). A parse error now,
  with the literal.
- `varpulis check` and `varpulis simulate` gave a parse error's message
  without its hint, which for these refusals is what says what to write.
  `Program::compile` now puts the hint under the message
  (`Error::Parse`), as it does a diagnostic's.
- An output field named `timestamp`. An output carries the event's time
  under `timestamp`, and a field of that name was left out of it, so
  `.emit(timestamp: a.ts, y: x)` published the event's time. E048, with a
  hint: name the field otherwise, `event_time` for example, or for
  `.select(timestamp)`, which reads the event's time, leave it out.
- An `.aggregate()` with no `.window()` before it in its stream, which has no
  window to be over: write it after the window, or add one. E093, which
  takes the place of the warning W001.
- Two output fields of one list with one name: `.emit(y: x, y: 7)` gave
  `y` 7. E049, with the place of both.

  Both are refused in each list where a name becomes an output field:
  `.emit()`, `.emit as T()`, an `emit` statement, `.select()` and
  `.aggregate()`, and in `.emit()` a name between backticks as a bare
  one. `event_type:` is not refused: it sets the type the output is
  published with (below, "an output names its `event_type` once").
- A call of a function that does not exist (E050), and a `regex_match`
  pattern that does not compile (E052), in every expression of a program:
  a method too (`name.to_lower()`), and in `.print()`, `.process()`, a step
  of `sequence(...)`, a branch of `merge()`, the argument of an aggregate
  and a function's body. A function of the program is no method: write
  `f(x)` for `x.f()`.
- A built-in called with other arguments than it reads (E051), the value
  before the dot of a method among them: `round(x, 1, 2)`, `substring(s)`,
  a named one, `round(x, decimals: 2)`, and `.filter()` or `.map()` without
  a lambda. In a call of a function of the program, `fn area(w, h)`, each
  argument may carry the name of the parameter at its place,
  `area(w: x, h: 3)`, wherever the call is written; another name, or
  `area(h: 3, w: x)`, is refused.
- An aggregate with nothing to compute from (E053): outside an
  `.aggregate()`, `.having(count() > 2)`, `.where(stddev(v) > 1)`,
  `.emit(n: count_distinct(user))` or `sum(v)` of a field declared as a
  number; in the argument of another aggregate, `max(v - avg(v))`; over the
  alias of a step, `sum(b.x * 2)`, `sum(coalesce(b.x, 0))`, `sum(b[0].x)`,
  `count(b.x)` or `len(b)`. Name the aggregate in the `.aggregate()` and
  read the name, `.aggregate(n: count()).having(n > 2)`; over a step, write
  `sum(collect(b).map(e => e.x * 2))`, `sum(b.x)` and `count(b)`. Where
  `b.x` is a list, declare the field so: `count(b.x)` is then its length,
  and in a stream that reads the matches by their name `sum(b.x)` its sum.
  Declare it too when it is named as its event or the event's alias.
- A method of the alias of the source, `a.len()` (E053) or `a.upper()`
  (E051) for `A as a`: the alias is the event, and a method is called on a
  field of it, `a.items.len()`.
- The events of a step read in the condition of a step (E054): `count(f)`,
  `f.LEN`, `first(f).x`, `f[0].x` or `sum(f.x)` in the `where` of a step, of
  a named pattern's step or of a `.not()`, or in a `.where()` before a `->`.
  They are known once the match is whole: write the condition in a
  `.where()` after the last step.
- A name that nothing gives (E055), with the names the event holds: after a
  `.select()`, an `.aggregate()` or an `.emit()`, in the stream and in the
  streams and steps that read it, `.having(total > 3)` after
  `.aggregate(n: count())`; after a sequence, a bare name or a name that is
  no step (`.where(x > 1)`: write `b.x`); a name between braces in the text
  of an `.alert()`; one that the topic of a `.to()` reads; and the key of
  `.partition_by()` that a `.select()` leaves out before the `.window()` or
  the `.aggregate()` that reads it. On a `merge()`, `Failed.reason` reads
  the events that come from the branch `Failed`, and is refused where that
  branch does not give `reason`. An event from outside may carry any field,
  and nothing is said of a read of it. `varpulis check` no longer warns
  (W035) that a name a `.select()` or an `.aggregate()` gives is not a field
  of the source's event. A type that a function emits and no `event`
  declares may come from outside too: a name that no function gives it is
  warned about (W055).
- A name that no match of a join gives (E055), in the join, in the streams
  below that read its matches as they are and in the functions they call:
  `Paymnt.amount`, where no source is `Paymnt`; `Payment.amount`, where two
  sources read `Payment`; and a field that a source does not give, in the
  `.on()` too. An event from outside may carry an object `Paymnt` or `Payment`:
  where a source is one, the first two load, and are warned about (W055) where
  they look like a mistake. `varpulis check` warns about a
  field that a source is not declared with (W034) in the operators of the join
  and in those of a stream below it, and about a bare name in the `.where()` of
  a join (W035) only where every source is declared.
- A `var` read in a stream, where the event holds no field of that name (E055):
  a stream reads none, since its value can change. Declare it `let limit = 5`.
  On an event from outside that is not declared with the field, it is warned
  about (W055).
- A number that equals no integer, written where an integer is read (E062): an
  index, `xs[2.5]`, the bounds of `range()`, the decimals of `round(x, n)`, the
  positions of `substring()`, `get()` and `set()`, what a `for` counts to, and
  the operands of `&`, `|`, `^`, `~`, `<<` and `>>`. It has no value there, nor
  has a constant that holds one.
- An event that extends itself, by way of others or not, or more than 32 events
  one above the other, and events that have more than 1,000,000 fields, all
  counted, from those they extend (E021).

### Fixed: an event is declared with the fields of the one it extends

`event Login extends Base:` has the fields of `Base`, and of what `Base`
extends, wherever each is declared. A field or a partition key that only
the parent declares is read without a warning (W034, W035).

### Fixed: the heartbeat example raises a device that falls silent

- `examples/iot/heartbeat_monitor.vpl` raises `device_offline` ten minutes after
  the last heartbeat of a device that sends no other. It comes with the events
  of two gateways.
- In `examples/hvac_demo.vpl`, a short cycle of a compressor starts on a unit
  that runs.

### Changed (breaking): results that change, in patterns

What a program gave before, and what it gives now, as the docs say.

- A closure that ends the pattern, `A as a -> all B where x > 0 as b`,
  under the default selection or `.stnm()`: a `B` its `where` refused, an
  event of another type or a new `A` ended it, and the `B`s after gave no
  match. Now it skips them, as the selection says. Under `.strict()` the
  first event it refuses ends it; a trend (`.increasing()`, a `where` on
  its own alias) ends at the first event of its type that breaks it.
- The same closure under `.longest()` or `.subsets()`: its match came out
  when an event ended it, and never when its `within` passed first. Now it
  comes out when its `within` passes, as an absence completes (below). With
  no `.within()` nothing ends it, and it is refused (E045).
- The same closure with no `.within()` under `.each()` or `.stnm()`,
  `A as a -> all B as b`: the next `A` ended each run. Now nothing would:
  every run would stay open, and past the run cap each new `A` would be
  dropped, counted only in `runs_dropped`. It is refused at load (E045);
  add `.within(...)`. A trend still loads, and so does a `.strict()`
  closure that can refuse an event: one with a condition, or in a pattern
  that reads another type. One with neither, `B as first -> all B as b`,
  is refused too.
- A closure with no alias, `A as a -> all B -> C as c` under `.each()`:
  one match. Now one per `B`, as with an alias.
- A match was dated when it completed, which could be before the latest
  event it holds. Now it is dated at the later of the two. A stream that
  reads a pattern stream sees the match at its new time, in its windows
  and in a `.within()` that starts from it.
- A match or an absence that holds an event whose time was guessed carried
  no `@time_unreadable`. Now it does. A window result still does not.
- Pattern partition keys (`partition by`, `.partition_by()` on a sequence)
  were compared as text: `7` and `"7"`, `true` and `"true"`, `null` and
  `"null"` shared a partition, and an event without the key shared the
  partition `""`. Now two events share one when their keys are equal as
  `==` says (`7` and `7.0` do), and an event without the key joins none:
  it opens no run, no run takes it, and it counts in
  `filters_without_value`. A snapshot's runs go back to the partition of
  their key on restore. Windows keep the old rule for now.
- `min(a, b)` and `max(a, b)` after a sequence returned `a`. Now the
  smaller or the larger of the two.
- A closure restored from a snapshot lost the count of events it had
  dropped: no `_kleene_truncated`. Now the match carries it.
- A `.where()` after the last step that reads that step's alias,
  `A as a -> B as b .where(b.amount > a.amount)`: the first `B` closed the
  run, and when the condition refused it the match was lost. Now the
  condition picks the `B` that completes the run, as a step's `where`
  does, and a later `B` that passes it gives the match.
- The same `.where()` reading the step's time,
  `.where(t.timestamp >= l.timestamp + 1500)`, still filtered the match,
  and lost the later transfer when the first came too early. Now it picks
  the transfer too, on the time the engine placed the transfer at, which
  the match carries.
- The same `.where()` after a named pattern, in the stream that reads it:
  `pattern P = Login as l -> Transfer as t within 1m` read by
  `stream S = P .where(t.user == l.user)` lost the user's transfer after
  another user's. Now the condition picks the transfer, for `S` only. A
  pattern that ends with an `and` or an `or` has no last step: a
  `.where()` that reads an event of that group still filters the match,
  and is warned about (W039).
- `t.event_type` after the last step read nothing: `.where(t.event_type ==
  "Transfer")` dropped every match, and `.emit(ty: t.event_type)` output
  no `ty`. Now it reads the type of the step's events, on the match and in
  a condition moved onto the step, and `first(b).event_type` and
  `last(b).event_type` read a closure's.
- A step's condition on the time, with eight runs or more waiting at the
  step: the index that finds the runs an event can complete read
  `timestamp` as a field of that name, where the condition reads the
  event's time. Ten logins carrying a `timestamp` field gave no match
  where three gave three. Now the number of runs changes nothing.
- Under `.subsets()`, every match carried the whole closure: `count(b)`
  and `sum(b.x)` were those of all its events in each match. Now each
  match holds its own subset: `count(b)` is 1 in the match of `{B2}`.
- A `.subsets()` closure restored from a snapshot lost matches, and its
  restored events had no alias: over A, B1, B2, B3, restored after B2, it
  gave 3 matches that all bound B3, where 7 come uninterrupted. Now it
  gives the matches it gives without the restore.
- An absence (`A -> NOT B within X`), or a closure that ends the pattern
  under `.longest()` or `.subsets()`, completed on the first clock of the
  pattern's types to pass its deadline. A B stamped inside the `within`
  but delivered after a faster A passed the deadline came too late: the
  absence was raised although B cancelled it, and the closure's match
  missed it. Now each waits for the clock of the type that can cancel or
  extend it, and of the type of each `.not()` clause, every negated step
  of `A -> NOT B -> NOT C` included. A type not read yet holds them as
  well: an `Ack` listed after the orders it answers raised a false alert.
  The idle grace releases it live, a grace after each deadline where it
  never comes; a replay releases it at the end of the input, and keeps the
  runs it holds until then. A type's clock covers all keys: where keys lag
  differently, `.watermark(out_of_order: X)` holds each deadline X longer.
  The end of the input completed none: it now releases the quiet types to
  the latest time read of the pattern's types, so an absence or a closure
  whose deadline that time has passed completes. The match is dated at its
  deadline, whichever event or tick passed it. A snapshot keeps the
  clocks; one written before takes them from its source clocks. A binary
  snapshot this version writes cannot be read by an earlier build, so a
  rollback does not restore it; JSON snapshots, which `varpulis-engine`
  writes, restore either way. A `.not()` event stamped past a run's
  deadline no longer cancels the run, as a step does not take one: the run
  may be waiting for those clocks. So `A -> B .within(10s) .not(C)
  .watermark(out_of_order: 30s)` over A at 0 s, C at 12 s, then B at 5 s
  now matches: the C, past the ten seconds, cancels nothing.
- Absences, and closures that end the pattern under `.longest()` or
  `.subsets()`, that one watermark passes complete in the order of their
  deadlines, one partition or several: those of one deadline by partition
  key, and those of one key in the order the engine created their runs. A
  run that completed or was cancelled before its deadline holds none, and a
  window below the pattern does not wait for it. A sequence restored from a
  snapshot completes them in the same order.

Results unchanged, now warned about: a step whose declared event lacks the
partition key, whose events no run takes (W035). `.partition_by(a.user)`
reads `user` on every step's event, as documented.

### Changed (breaking): a sequence's steps go forward in time (H45)

`A -> B .within(1m)` matched a B stamped before its A, by any amount: the
distance between them went negative and passed the window. The events of a
sequence often arrive out of time order (sources merged in arrival order,
partitions read interleaved), so a pattern raised matches for sequences
that did not happen in that order.

Now, under event time, an open run does not see an event stamped before the
latest event it holds: the event does not take a step of the run, does not
break its `.strict()` contiguity, and its `.within()` does not judge it. Two
events at the same time are in order, by arrival. The event can still open
a run, and a run whose latest event is not later than it can still take
it. Under processing time (`VARPULIS_SASE_TIME=processing`) nothing
changes.

- A closure, `A -> all B -> C`, takes no B stamped before A or before its
  previous B, in every emission mode: over A at 10 s, B at 5 s, 20 s and
  25 s, then C, `.each()` gives 2 matches where it gave 3, `.longest()`
  holds 2 Bs, and `.subsets()` gives 3 matches where it gave 7.
- An absence is not cancelled by an event stamped before it began:
  `A -> NOT C -> B` by a C stamped before A, a `.not(C)` by a C stamped
  before the run's first event. An absence after a closure is watched from
  the closure's first event, and a `.not()` from the run's first event: a C
  stamped inside the run still cancels it, even when it arrives after a
  later step.
- The operands of an `and` come in any order, all at or after the step
  before the `and`. An `and` that starts the pattern has no step before it,
  and a `.not()` goes by its earliest event: a forbidden event stamped
  before the run's earliest event is let pass, and cancels the run if an
  operand stamped at or before it comes later.
- A `.not()` still cancels a run for a forbidden event that arrives while
  the run is open, stamped after the event that will end the run, as before:
  the run's last event has not arrived to tell.
- An event whose time could not be read was placed at a time already read,
  which moves no clock. It is taken, and a `.not()` judges it, in the order
  it arrives, and it moves no run's time.
- A sequence over a window's results and the window over them pairs a
  result only with one dated at or after it.
- Events are not reordered: a step that arrives before the run that needs
  it is opened is still not matched, and an absence the run has passed is
  not cancelled by an event that arrives after.
- `LossCounters::sequence_steps_out_of_order` counts each event a run did
  not take for this reason and could have taken in a step (its type and its
  `where`, an operand's of an `and`, the first event of a closure read as
  the closure reads it), once per event at each pattern. That check counts
  nothing else: its reading counts no value left out, no event without a
  value and no call cut, whichever run answers first. An event hidden only
  from an absence is not counted. A host that reports the kinds of
  `LossCounters::iter()` reports it with no change; the playground shows
  it. A snapshot keeps it, the times each run goes by, the time it watches
  its absences from and the latest event a `.not()` let pass. A run
  restored from an older snapshot goes by the times of its events, and
  watches its absences from its earliest event.

### Changed (breaking): a time outside the clocks' range is no time (H46)

The engine's clocks count nanoseconds since the epoch in a 64-bit integer,
from 1677-09-21 to 2262-04-11. A time field that held a time outside that
range, in an accepted form, was taken: an `@timestamp` in the year 1600 or
3000, a `ts` in epoch milliseconds past 2262.

Now such a time is no time, as a form that is not accepted: the next time
field is read, and an event with none left has no usable time. It is marked
`@time_unreadable: true`, placed at a time the engine has read, counted in
`times_unreadable`, and moves no clock. This holds for every accepted form
(`ts` and `timestamp` in epoch milliseconds, RFC 3339 up to the year 9999,
`UtcTime`) and every decoder that reads them: the JSON decoder, the
connector helper and event files, where an `@` time past 2262 gives no time
either. An event a host builds and stamps outside the range
(`Program::feed`, `Engine::process`) is read the same way. A `TimeHint`
outside the range was already ignored.

- Deadline and clock arithmetic is checked: a `.within()` or absence
  deadline, a watermark, a lateness bound, a join's window, a session's gap
  and a sliding window's slide. A deadline past 2262 is the last instant of
  the range, which no time read is after, so the run does not expire; a
  snapshot keeps it there and restores it there. A `timer()` whose next
  deadline would be past 2262 does not fire again, and
  `Program::next_deadline` leaves it out; it fired at the last instant.
- A run keeps the `.within()` it was given. An `and` operand stamped before
  the run's first event moves the deadline back by that span, also when the
  deadline was held at the last instant; the span used to be read back from
  the deadline.
- A duration past 292 years in `.window()`, `.window(session: ...)`,
  `.allowed_lateness()` or `.watermark(out_of_order: ...)` is read as
  written. It became a negative span.
- A snapshot drops none of the engine's clocks or a run's times: each is
  held to the range.
- A run restored from a snapshot written before H45 watches a middle
  absence, `A -> B -> NOT X -> C`, from the step before it, as the run that
  never stopped does. It watched from the run's earliest event, so an X
  stamped between A and B cancelled it. An absence after a closure is still
  watched from the run's earliest event.
- A restore counts, in `runs_dropped`, the runs it drops for a partition key
  their first event does not hold. The snapshot's count replaced them.

### Changed (breaking): each evaluation, and each input event, runs under a budget

Each evaluation of VPL the engine makes runs under a budget, `EvalBudget`
(ADR-009): a `.where()` on one event, the fields of an `.emit()` or of a
`.select()` on one event, the call of a `.process()` function, a sequence
step's condition, a top-level variable's initial value, an alert's
message, the line `.print()` writes for one event, the text `.log()`
writes. Each input event runs under a budget too, across all the
evaluations it causes.

- Steps: a step is a unit of work bounded by a constant. Each node of an
  expression evaluated, statement run, condition of an `if` or of an `elif`
  evaluated, loop pass and user-function call takes one, and so does each
  element a built-in function or the nesting check works through (an element
  of a list or a map, a part `split` makes, a match `replace` replaces, a
  comparison `unique` makes) and each 256 bytes read, hashed, compared or
  copied, the pattern of a search included each time it is searched for.
  `regex_match` pays for its search, and for compiling a pattern that the
  program does not write. Bytes: each value the evaluation builds pays what it
  allocates before it is built: a string its bytes, a list its own allocation
  and 24 bytes a slot, a map its own allocation, its table and an entry per
  key, an emitted event the size it takes once emitted, each allocation a
  list, a map or a text grows into, the line `.print()` writes and the text
  `.log()` writes, and the scratch space of `unique`, `sort` and the functions
  that read a list's numbers. A value it reads and keeps is shared, and costs
  no byte. What it gives takes at most its bytes too, written out in full, each
  name of a field or of a map at its length: the events it emits, all together,
  and each list or map for a top-level variable or for an aggregate.
  The defaults are 1 000 000 steps and 64 MiB per evaluation
  (`EvalBudget::DEFAULT`). Over the repository's tests, examples and
  documented programs, run on the inputs the tests use, the most one
  evaluation took is 247 911 steps, for a pattern that an event brings, and
  about 520 KB.
- Each input event runs under a budget of its own across the evaluations it
  causes, in every stream, stage and run of a pattern it reaches: their
  steps come off its steps, and the events they emit, held until it is done,
  off its bytes, each at its size written out in full, the names and the
  values in it included, whatever they share with another event or with the
  program.
  So do the copies of events the engine makes and holds until it is done: an
  event a stream passes on under its own name, the output's copy of an event
  that something else still holds, the copy an `.enrich()` or a `.score()`
  adds its fields to, the copy of a late event a side output takes. Every
  event emitted counts once until the input event is done, even if a later
  operator drops it; the events of an evaluation that is cut are not emitted
  and do not count. An `emit` statement emits only in a `.process()` call:
  elsewhere it builds its event under the evaluation's budget alone, and
  drops it. An evaluation starts with the lesser of its own budget and what
  the input event has left. An input event is an event given to the engine,
  each event of a batch included, each window or session that time closes,
  and the matches a pattern's absences complete at one deadline; each
  session that a sweep of the wall clock finds expired is one too. The
  defaults are 128 000 000 steps and 256 MiB per input event
  (`EvalBudget::EVENT_DEFAULT`), and 5 000 steps more for each event that a
  window gives while it is handled. Over the repository's tests, examples and
  documented programs, the most one input event took is 1 004 500 steps and
  6 800 000 bytes of emitted events and of the copies it held, their values
  included.
- A comparison or a hash that walks through a list, a map or a text of more
  than 256 bytes takes its steps wherever the engine makes it, an expression
  aside too: two fields that a sequence's step compares, the key of a
  `.partition_by()` and of a join's `.on()`, each value that `count_distinct`
  counts, the fields of the events that a `.pattern()` reads. When it is cut,
  the comparison does not hold, and neither does its `not`; the event has no
  key, and is dropped as one that lacks the field; the count has no value.
- An evaluation that goes past its budget, or past what its input event has
  left, is cut, as one whose calls nest too deep is: it has no value, the
  `.where()` and the `.select()` drop their event, a text `.log()` writes is
  written as `null`, as are the value a `.print()` was writing and each
  after it in its line, and it counts in `calls_cut`. A copy past the bytes
  its input event has left is not made: the event goes no further, and it
  counts in `calls_cut` too. That counter counts the evaluations cut for any
  reason (calls nested too deep, steps or bytes spent, a value nested too
  deep, the input event's budget spent) and the copies not made. The engine
  logs the reason, at most once every ten seconds per thread.
- Lists and maps nest at most 64 levels (`MAX_VALUE_DEPTH`). An evaluation
  that would build one deeper is cut. A list or a map the evaluation built
  is walked when a new one takes it in, down to the depth left, a step for
  each element and entry.
- A `while` loop has no cap of its own: it runs until it ends or the
  budget is spent, as a `for` loop does.
- A top-level variable whose initial value is cut refuses the program at
  load, in `Program::compile` and `Program::check`, with the variable's
  name and the reason.
- `for` over `a..b`, `a..=b`, `range(a, b)` or an integer counts through it
  without building a list. A range used as a value pays its steps and its
  bytes before it is built.
- `filter` and `map` give their lambda the names it reads once per list, and
  `unique` hashes the values it keeps (the first of each group of equal
  values, in order): each takes time in proportion to its list.
- An `.alert()` message puts each field's text in place of its `{field}` in
  one pass over the template: the text put in is not read again. The
  message is built under the budget: past it, it is cut and counted, and
  the alert is not sent.
- A host sets the budgets per program: `CompileOptions::eval_budget`,
  `CompileOptions::event_budget`, `Program::eval_budget`,
  `Program::set_eval_budget`, `Program::event_budget` and
  `Program::set_event_budget` in `varpulis-engine`, `Engine::eval_budget`,
  `Engine::set_eval_budget`, `Engine::event_budget` and
  `Engine::set_event_budget` in `varpulis-runtime`. A hot reload keeps
  them. Bytes past `isize::MAX`, the most one allocation may take, are
  taken as `isize::MAX`.
- An emitted event goes to the output channel, or into what
  `Program::feed` returns, as the evaluation built it: it is copied only
  when something else holds it, and the copy comes off its input event's
  bytes.

### Changed (breaking): a restore reads back what the snapshot holds

A snapshot reads back as it was written: each float, each value as deep as
the engine holds values, an event's fields in their order. The format is
the same but for a float that is not finite. A snapshot written by an
earlier version reads at this one, and resumes as the run that never
stopped, when its floats are numbers and its lists and maps nest at most
64 levels. One holding a list or a map nested deeper is refused with a
depth error (below), and the engine is left as it was.

- In JSON, a float that is not finite is written as the string `"NaN"`,
  `"inf"` or `"-inf"`; MessagePack (`binary-codec`) writes it as a float.
  The reader takes a number or one of the three strings, in either
  format, and a null, which an earlier version writes for all three in
  JSON and which reads as a NaN. It refuses anything else. A build where
  serde_json has its `arbitrary_precision` feature, which Cargo turns on
  for every crate once one crate asks for it, hands a number it does not
  read as a 64-bit integer over as a map holding its text: the reader
  reads it as the number, and refuses one past the floats, such as
  `1e400`, as a build without the feature does. Every float reads back
  bit for bit, but a NaN written as `"NaN"`, which reads back as
  `f64::NAN`. The engine treats every NaN as one value: `==`, hashing,
  partition keys, the aggregates (which skip a NaN), `sort()` (which has
  no value for a list holding one), the predicate index, `min` and `max`,
  display and JSON output.
- serde_json's `float_roundtrip` feature is on in the workspace: every JSON
  number Varpulis reads is read correctly rounded, in event payloads, in
  `Emit::to_json` and in snapshots, and so is every number a host's build
  parses with serde_json, as Cargo unifies features. `Emit::to_json`,
  which reads the payload back, holds each float as the payload writes it.
- A list or a map in a snapshot nests at most 64 levels
  (`MAX_VALUE_DEPTH`), as in the engine, where no value the engine builds
  nests deeper, the maps a match builds of its events included (below).
  Writing a state that holds a deeper value, which only a host can bring,
  in an event it feeds or a variable it sets, is refused with `a list or a
  map nested deeper than 64 levels` (`codec::serialize`, so
  `Program::snapshot` and the checkpoint stores);
  `Engine::create_checkpoint` copies such a value down to 65 levels, `Null`
  below. A restore refuses such a value with the same error, read from a
  document within the bound below or held by a checkpoint made in memory
  (`Engine::restore_checkpoint`), and a partition key nested deeper than 64
  levels with `a partition key nested deeper than 64 levels`.
  `JoinBuffer::restore` drops an event filed under such a key when its own
  field gives no key either, and counts it in `events_without_key`, which
  an engine adds to `filters_without_value`.
- An event that a step took, given as a value, nests at most 64 levels: a
  field nests at most 63 in the map of `first(a)`, `last(a)` or `a[i]` and
  in the list of `collect(a.f)`, and 62 in a map of `collect(a)`. A deeper
  field is left out there, and counts in `values_left_out` each time a map
  or a list leaves it out; `a.f`, `first(a).f` and `a[i].f` read it on the
  event itself.
- A snapshot's checkpoint nests at most 203 levels in JSON: 10 levels of
  structs, from the checkpoint down to the fields of an event that an open
  run holds in a snapshot of v0.11.0, 3 for each of 64 nested maps, and 1
  for the value at the bottom. A checkpoint nested deeper is refused with `a
  document nested deeper than 203 levels`. The reader first reads a document
  under serde_json's own limit of 128 levels. A document this read refuses
  is checked in one pass that skips strings, and, within the bound, read
  again with no limit of serde_json's own, which gives the value or the
  error. With `binary-codec`, the MessagePack reader has the same bound, 138
  levels, a map taking 2 levels there and the value at the bottom none; a
  checkpoint nested deeper holds a value nested past 64 levels, and is
  refused with `a list or a map nested deeper than 64 levels`.
- A restore refused for any of these leaves the engine as it was.
- An event's fields, and the events an open run holds under its aliases,
  are written and read back in their order. The JSON is an object, so a
  snapshot written by an earlier version reads in the order its file has.
  In memory a run holds its aliases in an `FxHashMap`, so the order of a
  match's alias fields after a restore can differ, in rare cases, from the
  run that never stopped.
- `SerializableEvent::fields` is an `IndexMap<String, SerializableValue,
  FxBuildHasher>`, and `RunCheckpoint::captured` an `IndexMap<String,
  SerializableEvent, FxBuildHasher>`. `PartitionKey::from_snapshot_text`
  takes the depth it reads and returns `Result<PartitionKey, KeyTooDeep>`.
  `codec::deserialize` reads a type that implements `codec::Snapshot`,
  `EngineCheckpoint` or `Checkpoint`, which gives the depth it can reach.
  `EngineCheckpoint::check_partition_texts` reads each partition key a
  checkpoint holds as text; `Engine::restore_checkpoint` calls it before it
  changes anything.

### Changed (breaking): a float is finite, and no value is made up

An operation has a value or none. An expression without a value makes a
`.where()` drop the event, counted in `filters_without_value`, and an
`.emit()` leave the field out, counted in `values_left_out`.

- A float that an operator, a built-in function or an aggregate computes
  is finite. A result past the floats, about 1.8e308 on either side of
  zero, or one that is not a number, has no value: in arithmetic
  (`1.0e200 * 1.0e200`, `2.0 ** 4294967297`, `(-8.0) ** 0.5`), in the
  math functions (`sqrt(-1.0)`, `log(0.0)`, `log10(0.0)`, `exp(1000.0)`,
  `pow(10.0, 400.0)`), in `sum`, `avg` and `variance` of a list, and in
  `to_float` of text that reads as such a float (`"inf"`, `"NaN"`,
  `"1e400"`). The outputs of `.score()` and the result of a scalar
  function a host registers are not held to this rule.
- An aggregate whose result is past the floats has no value: a window's
  aggregate for that window, on the row path and the columnar path alike,
  and an aggregate of the events a closure took (`sum(b.v)`,
  `stddev(b.v)`) for that match. A window leaves the field out of its
  result and counts it in `values_left_out`, and its other aggregates keep
  theirs. The state an aggregate keeps may hold such a float while its
  window runs. An aggregate field that combines aggregates has no value
  when one of them is past the floats: `1.0 / sum(x)` over two readings
  of 1e308 is left out and counted once, as `sum(x)` is.
- A float literal past the floats, such as `1.0e999`, is refused at load
  with an error that names it, in an expression, an operator's argument
  and a config value. An operation on literals whose float result has no
  value is refused at load (E062), with why, and quoted as VPL reads it
  back: `1.0e200 * 1.0e200`, "the result is past the floats";
  `(-8.0) ** 0.5`, "a number below zero to a power that is not whole is
  not a number". A name keeps its backticks (`` sum(`cs-uri`) / 0 ``), and
  the least integer is written `(-9223372036854775807 - 1)`.
- A float reads as an integer when it is finite and within the 64-bit
  integers, truncated toward zero: 2.9 gives 2 and -2.9 gives -2.
  `Value::as_int` and `ConfigValue::as_int` change to this rule, and give
  `None` for a NaN, an infinity and a float past the integers (9.3e18).
  `Event::get_int` reads through `Value::as_int`. In VPL, a slice bound or
  a range bound with such a float has no value, and a `for` over such a
  range runs no pass.
- A slice follows the rule of Python slices. A bound below zero counts
  from the end, a bound past either end stops at that end, and a start at
  or past the end gives an empty slice: `"abc"[:-1]` is `"ab"`, `xs[-2:]`
  is the last two elements.
- `get(xs, i)` and `set(xs, i, v)` count a position below zero from the
  end, as an index does (`get(xs, -1)` is the last element), and have no
  value outside the list, for `i >= len` and `i < -len`.
- A map literal leaves out a key whose value has none, and counts it in
  `values_left_out`: `{"a": missing, "b": 1}` is `{"b": 1}`.
- A value left out counts in the `values_left_out` of the stream whose
  operator evaluated it, whatever that operator is: a `.having()`, a
  sequence step's condition, a `.pattern()` matcher, `.print()`, a
  `merge()` source's `.where()` and an `.enrich()` key included. A step's
  condition counts a value it leaves out once for each run that reads the
  part that leaves it out, in the order the next section gives.
- A `.to()` topic and an `.enrich()` key are text, which `Value::key_text`
  writes: a string as it is, and an integer, a float or a boolean as
  `to_string` writes it. Null, a list, a map, a timestamp and a duration
  give no text, and the topic or the key has no value. Two values with the
  same text are one key.
- An `.enrich()` key without a value looks nothing up and caches nothing,
  and counts in `values_left_out`. The event goes on as after a failed
  lookup: with the fallback, `enrich_status` `"error"` and
  `enrich_latency_ms` 0, or, without a fallback, no further.
- A duration divided by an integer is exact, rounded to the nanosecond, a
  half away from zero, as a duration divided by a float is rounded:
  `(1ns * k) / 1` is `1ns * k` for every `k`, the largest duration
  included. A divisor of zero, and a result below zero or past 292 years,
  have no value.
- The `.evt` reader and the CSV converter read a number as a finite float.
  Text that reads as a float past the floats or not a number (`inf`,
  `-inf`, `nan`, `NaN`, `Infinity`, `1e400`, `-1e400`) is read as that
  text, a string: compared with a number in a `.where()`, or computed with
  in an `.emit()`, it has no value.

### Changed: a step reads its condition in one order

- A sequence step reads the parts of its condition joined by `and` in one
  order. First, once per event and before any run reads anything, the
  `.where()` of the stream it names, then each part that reads the event
  alone (`region == "eu"`, `len(tags) > 3`), in the order written: when
  one does not hold, no run reads more. Then each run reads each equality
  between a field of the event and a field of an earlier event
  (`id == a.id`), then its other comparisons of that kind
  (`price > a.limit`, `price > a.limit * 1.5`, `price > a.limit * -1.5`,
  `tag != a.tag`), then the rest, each group in the order written. A run
  stops at the first part that does not hold. The same order holds for a
  closure, an absence (`-> NOT B where ...`), an operand of an `and` and a
  `.not()`. The order does not change whether a run takes an event, unless
  the input event's budget runs out: it changes the steps each run spends,
  and so which evaluation is cut. The parts read once per event spend
  from that budget before any run, and a cut there cuts the step for
  every run.
- An earlier event is one that a step before this one took, named by its
  alias. A step that binds the same alias again still reads that event
  under it. Any other `name.field` reads the event (`m.user`, a field of a
  map `m` the event carries).
- A part reads the event alone when it names no earlier event and calls
  only built-in functions, `.filter()` and `.map()` included when their
  lambda names no earlier event. Every run waiting at the step would give
  it the same verdict. A part that calls a function the program defines
  (`fn`), or whose lambda names an earlier event, is read by each run. An
  operand of an `and` that waits for a sibling holds the event unread:
  once the sibling has matched, each run reads the whole condition of the
  event it holds, the parts that read the event alone with the rest. A
  host that gives the engine its own evaluator (`SaseEngine::set_evaluator`)
  tells it which expressions read nothing but events through
  `ExprEvaluator::reads_only_events`. By default it answers `false`, and
  each run reads every part.
- A closure whose condition reads its own alias
  (`all B where v > b.v as b`) reads its first event once. When the event
  the step before took carries every field the condition reads through
  the alias, the condition reads that event under the alias. Otherwise,
  and when no step comes before, the condition is read in three values
  only, in the order above (the parts that read the event alone first,
  once per event), a read of the alias unknown, and the event is
  taken unless the condition is false whatever the alias would hold:
  `not (if b.v > 1.0 then true else true)` takes no first event. An
  arithmetic, bitwise, comparison or membership operator other than `is`
  has no value when an operand has none, whatever the alias holds, and
  `<`, `<=`, `>`, `>=` and the arithmetic and bitwise operators have none
  when an operand is `null`, so `v > b.v` and `.increasing(v)` take no
  first event without `v` or whose `v` is `null`, and `(k & b.k) == 0`
  none without `k`, as at the closure's later events. An `if` reads its
  condition and its branches by their value, as at the closure's later
  events: `true` and `false` take their branch, any other value, or none,
  gives the `if` none, and an `and` read for its value is false when an
  operand has none. `if flag > 0 then v > b.v else true` takes no first
  event without `flag`, and
  `if flag > 0 and v > 0.0 then v > b.v else true` takes `else`. A part
  without a value that makes the condition false counts the event once in
  `filters_without_value`, as at the closure's later events, and a part
  that reads the alias counts nothing else.
- In `-> B where region == "eu" and price > a.limit`, the step reads
  `region == "eu"` once per event, then each run reads `price > a.limit`:
  a B whose `region` is `"us"` counts nothing, with or without `price`,
  and a B in `"eu"` without `price` counts once in `filters_without_value`
  when a run reads `price > a.limit`. A part read once per event counts a
  value it leaves out once per event in `values_left_out` when a run waits
  at the step, however many wait, even when every run waiting hides the
  event; a part of the rest counts it once for each run that reads it. A
  run in a closure waits at the closure and at the step after it, and a
  run before an `or` waits at each alternative it is still open to: the
  parts read once of each of these steps count, even when another of them
  takes the event. In
  `A as a -> all B where k == 1 -> B where status == "x" and price > a.limit`,
  a run that holds a B waits at both steps, and a B without `status` that
  the closure takes counts once in `filters_without_value` at the step
  after it. A step after the first that no run waits at reads nothing and
  counts nothing, and so does an absence no run watches and a `.not()`
  while the sequence holds no run. In a partitioned sequence, these runs
  are those of the event's partition. The stream's `.where()` counts
  nothing at the step.
- While the input event's budget lasts, what a step's condition counts
  in `values_left_out` and `filters_without_value` is the same with 7 runs
  waiting as with 8, where the engine files the runs by these
  comparisons. An event that gives one of them no value (a missing field,
  a string against numbers) is offered to every run that reads it, and a
  run for which one of them has no value is not filed. An event that the
  parts read once per event refuse is offered to no run of the step. A
  run the engine finds in its files is judged where it is filed, and
  leaves them only when it takes the event or ends.
- A snapshot records whether each predicate index was on, the pattern's
  and each partition's, and a restore puts each back so. A snapshot
  without that record restores each index on when it holds 8 runs or
  more.
- In event time, a program restored from a snapshot gives what the program
  that never stopped gives, while the budget of each event lasts: the same
  results, in the same order, and the same counts (for windows and joins,
  below). A run that leaves an `or` is filed in the index when the pass that
  settles its families ends.
- A snapshot keeps a pattern's times to the nanosecond: its watermark, its
  latest time, and each run's start and deadline, in `_ns` fields beside
  the millisecond ones, which stay. Each event a snapshot holds keeps its
  time in `timestamp_ns` beside `timestamp_ms`, when that time is between
  the years 1677 and 2262, so `match_duration_ms` and `match_rate` read the
  same after a restore. A restore reads the nanosecond fields when present.
  Windows and joins keep theirs to the nanosecond too (below).
- Under processing time (`VARPULIS_SASE_TIME=processing`), deadlines
  follow the wall clock, which goes on while a program is stopped: a
  restore can give other matches there.

### Changed (breaking): a step's condition reads the earlier events in place

A condition that computes on an earlier event (`v > a.v + 1000`, a function,
a method) reads it where the waiting run holds it: what it costs depends on
the fields it reads, not on what else the event holds.

A user of `varpulis-runtime` changes this: `SequenceContext` takes a
lifetime, `SequenceContext<'static>` for one that holds its events itself,
and its `captured` is a `Cow` of a map of `SharedEvent`.

### Changed (breaking): a restored program goes on as the one that never stopped

In event time, a program restored from a snapshot gives what the program
that never stopped gives: the same results, in the same order, and the same
counts, whether it was just compiled or went on past the snapshot. Where the
budget of an event runs out, it can do so at another run in each of the two,
and each counts the cut. This holds for the snapshots this version writes.

- A restore replaces the state a program holds, whatever it did since the
  snapshot: the clock of each event type,
  the latest time read of each type, the watermark of each source, and
  each window, sequence and join are the snapshot's. A count window
  partitioned by a key keeps none of the keys opened since, and a stream
  the snapshot holds nothing of starts afresh. What the host set stays:
  the budgets, the functions, the sinks, the outputs not yet taken, the
  idle grace, the context name and the side outputs of late events.
  `Program::losses` counts on: what the program counted before the
  restore stays counted. A snapshot the restore refuses leaves the
  program as it was.
- A time window keeps its times to the nanosecond in a snapshot: the end
  of the last window it closed, its clock, and a sliding window's next
  start, in `closed_through_ns`, `clock_ns` and `window_start_ns` beside
  the millisecond fields, which stay. A restore reads them first. A
  restored window takes and refuses the events the window that never
  stopped takes and refuses, gives its results at the same events, and
  closes the windows of its keys in the same order.
- Each source of a join has a clock, the latest time of an event the join
  has taken from it. Two events match when they are stamped at most the
  join's window apart. The join holds an event of a source while it is
  not older than the source's bound: the lowest clock among the other
  sources, never below the newest clock less the lag, less the window. A
  source that has given no event counts at the newest clock less the lag.
  The lag is one window, or what the join's window sets with `lag:`
  (below). An event older than its source's clock less the
  window, or than the newest clock less the lag and the window, comes too
  late: it joins nothing, gives nothing in an outer join either, is not
  held, moves no clock, and counts in `late_events`. Any other event is
  matched, for each other source, with the event of its key that the join
  took last among those the source holds within a window of it. When a
  key holds 1,000 events of one source, the join lets go of those older
  than the source's bound, then of the first it took.
- A join reads a window's result as an event of the time it carries, that
  of the window's last event. A window partitioned by a key gives its
  results the earliest end first, and by key at one end, so they can
  come out of time order by up to the window's length, with the input in
  time order. A join with a shorter window than the windows that feed it
  counts some of their results as late: `examples/hvac_demo.vpl` joins
  two windows of 5 minutes partitioned by zone within a minute.
- A snapshot keeps the clock of each source of a join to the nanosecond,
  in `source_latest_ns`, and each key's events in the order the join took
  them. A restore reads each event's time from the event, to the
  nanosecond.
- A snapshot written by an earlier version keeps some times to the
  millisecond, and a restore reads them so. One older still keeps its
  events' times to the millisecond too, and neither the end of the
  windows given nor the clock. After a restore from either, a time window
  can take an event that the program that never stopped refused as late,
  or the other way round. It can close at another event and hold other
  events, and so can the windows that open after it. It can give again a
  result it gave before the snapshot, dated to the millisecond, and
  results can come in another order. Such a snapshot keeps no clocks for
  a join: the restore gives each source the latest time of its events the
  snapshot holds. A key that it filed under two texts holds its events in
  time order.
- `LossCounters::late_events` counts the events a join drops for coming
  too late, and `JoinBuffer::late_events` gives the join's count.
  `JoinCheckpoint` has `source_latest_ns`, `WindowCheckpoint` has
  `closed_through_ns`, `clock_ns` and `window_start_ns`, and
  `PartitionedWindowCheckpoint` has `closed_through_ns` and
  `window_start_ns`, each last and optional.

### Added: a join's window says the lag it tolerates

- `.window(1m, lag: 5m)` on a join sets its lag, a duration of zero or
  more. A source's events come too late when they are older than the
  newest clock less the lag and the window, so a source can run behind the
  newest by up to the lag and the window, six minutes here. Without
  `lag:`, the lag is one window. `lag: 0s` gives the join one clock, the
  newest.
- Of each source, the join holds at most:
  - the events of the lag and the window behind the newest clock, those
    not older than the source's bound: the join lets go of the others
    each time a clock moves;
  - 1,000 events per key, also after a restore;
  - one entry per key in the source's index, which finds the events the
    bound has passed so that the join lets go of them.
- After a burst of keys, a source's key map gives room back once its keys
  fill less than a quarter of it, down to room for twice its keys. A map
  with room for 1,024 keys or fewer keeps it.
- `lag:` on any other window is refused when the program loads (E080), and
  so is a lag below zero or one that is not a duration the load reads
  (E061). The longest the parser reads, `9223372036854775807ns`, holds each
  bound to the clocks' range.
- A snapshot does not write the lag: a restore takes the program's.
  `JoinBuffer::with_lag` sets the lag from Rust; below zero, it is zero.
- `WindowArgs` has `lag`, an `Option<Expr>`: an AST serialized without it
  reads, and code that builds a `WindowArgs` with a literal names it.

### Changed (breaking): a window's result carries its window's last instant

- The result of an `.aggregate()` over a time window carries the window's
  last instant, the latest time an event of it can carry: for a window from
  9:00 to 9:05, 9:04:59.999999999, and for a session, its last event plus
  the gap. It carries that time on every path that closes the window: the
  clock, the end of the input, and a sweep of the wall clock, which runs
  each session it finds expired through the stream on its own, the earliest
  first. It carries it whatever events reach the `.aggregate()`, through any
  filter between the two, held to the latest time a date holds. A count
  window's result carries the time of its last event.
- The windows a clock closes together give their results by last instant,
  the earliest first, and by key when two end together, so the results of
  a partitioned window leave in time order.
- A clock closes a stream's time windows 64 at a time, through a list the
  engine keeps from one close to the next: a batch that closes many
  windows holds no list of them all.
- A time window that feeds an `.aggregate()` holds the streams below it
  back by its `.watermark()` only: each result still to come carries a
  time at or after the clock that closed its last window. A window over
  such a window closes as soon as the clock passes its own last instant,
  in the same pass as the window above when one event moves the clock past
  both. A tumbling or sliding window whose events go on holds the streams
  below it back by its length.
- A stream that closes on the clock, a time window or a pattern that time
  completes, reads no session window whose events go on, through any chain
  of streams: the program is refused when it loads (E017), by the
  validator and by the engine. The message names both streams and asks for
  an `.aggregate()` after the session window. Events out of order that
  join a session take it back as far as where the session before it
  closed, so nothing bounds how far before the clock the events of such a
  window lie. A join, a count window and a stream that only emits may read
  one. The chain runs through them, so a time window below a join that
  reads one is refused. The check reads the program alone: a pattern that
  time completes is refused under `VARPULIS_SASE_TIME=processing` too.
- Time completes a pattern with a `NOT` step, and one that ends in a
  closure under `.longest()` or `.subsets()`, the mode a closure takes
  when none is written and its condition reads a field of its alias
  (`x > b.x`). A bare alias in a condition names a field of the event. The
  validator reads a pattern as the engine compiles it, however its steps
  are joined: `(A or B) -> C -> all D` ends in a closure.
- E045 refuses a closure that ends a pattern and that nothing ends, read
  as the engine compiles the pattern, however its steps are joined: no
  `within` bounds it (a stream's `.within()` bounds the sequence written in
  it, a named pattern's `within` the pattern), it is not a trend, and under
  `.strict()` it refuses no event: it has no condition, and the pattern
  reads no type but its own, in its steps and its `.not()`s. A step written
  in a stream, or a `.not()`, that names a stream which only filters reads
  that stream's source, with its filter; a bare alias in a condition names
  a field of the event. Its message and hint name the bound that applies:
  `.within()` for a sequence written in a stream, the `within` of
  `pattern P = ...` for a named pattern.
- `EventTimeWindow` has two provided methods, `last_instant` and
  `close_next_dated`. Each time window has `close_through_dated`, and a
  session window and a partitioned session window `check_expired_dated`:
  each closed window with where it ends, a `WindowEnd`, which gives its
  last instant. `time_range::just_before` is a time less a nanosecond, held
  to the clocks' range.
- `Expr` has `reads_alias` and `alias_reads`, what reads a pattern step's
  alias in a condition, and `calls_a_function`: the validator and the
  pattern engine share them.

### Fixed: what a sweep closes reaches the streams below

- A session that a sweep of the wall clock closes
  (`Engine::flush_expired_sessions`, which a context runs for its session
  windows) runs below its window as a session the clock closes, and its
  result goes where the clock sends one: to the streams that read the
  stream, and to the output if the stream sends its results there. The
  sessions go the earliest first, and by key at one instant. The streams
  below take each result under their lateness and hold-back rules, and
  count what they drop in the counters the clock's results count in. The
  sweep takes the sessions of several streams in the order a pass takes
  closes (see "one pass takes its closes in time order").
- A session window closes many sessions at once in time in proportion to
  their number.

### Fixed: a stream that reads the type of an `.emit as` is below the stream that emits it

- A stream reads another by the type its results carry: the stream's name,
  or the type of its `.emit as`. Read either way, it is below that stream.
  Its clock waits for the types feeding the stream above, held back as the
  stream above holds them. The clock, the idle clock, the end of the input
  and a sweep close the windows and absences above first, so what they
  give reaches it before it closes. A program gives the same results
  written either way. `Engine::topology()` draws the edge from the stream
  above, and no node for the type.
- `.allowed_lateness()` judges an event on the clock the stream's windows
  close on, held back the same way, whether the stream holds a window or
  not. On a stream that reads the type of an `.emit as`, it judges the
  events of that type that come from outside.
- A type that streams make has a clock of its own only when events of that
  type also come from outside. A stream that reads such a type waits for
  that clock as well as for what the streams that make it wait for. A
  stream's name is such a type too.
- `.allowed_lateness()` judges an event on the clocks as they are, and the
  event then moves the clock of its type as it would without the lateness.
  A type's first input event with a usable time starts its clock even when
  every stream of the type drops it, for an input type and for a type that
  streams make. A type that comes behind the others from its first event
  then holds back the windows it feeds and the lateness of the streams it
  feeds, whether or not a stream without lateness reads it too. With an
  idle grace set, the type's silence counts from that event.
- A named pattern whose step reads by its name a stream that emits `as T`
  is refused, as the same read is in a stream's source, a branch of a merge
  or a join, a step of its sequence and a `.not()` (E043): the step reads
  `T`.

### Changed (breaking): a batch gives what its events give one at a time

- A batch gives what its events give fed one at a time, in
  `Engine::process_batch_sync` and in the hosts that feed batches, such as
  `Program::feed_batch` and the WASM build's `processBatch`. The windows and
  absences that each event ends give their results, which reach the streams
  below and the output before the next event of the batch runs. Each stream
  gives the same results, at the same times and in the same order, and the
  same counts.
- An event stamped before another of its batch is late once that one has
  closed its window, as fed one at a time. `.watermark(out_of_order: ...)`
  holds the windows for it.
- The timers due together, in one call to `Program::fire_due` or before
  one event under `TimerClock::EventTime`, run as one batch: a window that
  one of them closes gives its result before the next one runs. A host
  that feeds one event at a time (`varpulis simulate`, a Vejas detect unit,
  which calls `feed_json_with_time` per message and `fire_due` on its
  clock) sees this change there alone.
- `.to()` hands its sink a batch's consecutive events of one type in one
  call only when its stream alone reads that type, declares no
  `.allowed_lateness()`, and no stream reads its results. Otherwise it
  hands it what each input event gives.
- `process` hands the output what the streams emit for its event as a
  batch does, so under an input event's byte budget
  (`Engine::set_event_budget`) one event at a time gives the results a
  batch of the same events gives.

### Fixed: one pass takes its closes in time order

- When one pass closes the windows and absences of several streams, for an
  event that moves the clocks far or at an idle tick, it takes their closes
  in time order: the earliest last instant first, and at one instant a
  stream before the streams that read it. An absence takes its place at its
  deadline. What each close gives reaches the streams below, and the output,
  before the next close. The end of the input takes the streams one after
  another instead (see "the end of the input completes every wait its results
  pass").
- So one pass gives the results of `.aggregate()`s and the matches of
  absences in time order, but for two things that come after their time.
  A window that a `.watermark()` keeps behind an absence above it closes
  right after the match or the cancellation that lets it. A window
  whose events go on gives them at their own times when it closes, and
  what they start or feed comes then.
- Within the pass, a join, a sequence or an absence below two windowed
  streams takes their results as it takes the same results fed in time
  order after what the earlier passes gave it: a join drops none of them
  as late behind a later result of the other stream from the same pass,
  but for those two things. A result behind the clock its type has reached
  is late, and the lateness rules apply to it as to an input event.
- The end of the input completes every absence whose deadline the latest
  time read of the types feeding its pattern, or of the events and results
  the pattern reads, has passed (see "the end of the input completes every
  wait its results pass").
- A sweep of the wall clock (`Engine::flush_expired_sessions`) takes the
  sessions of several streams in the same order.

### Fixed: the end of the input completes every wait its results pass

- At the end of a bounded input (`Engine::flush_end_of_input`,
  `Program::end_of_input`, `varpulis simulate`), every absence, and every
  closure that ends its pattern under `.longest()` or `.subsets()`,
  completes once the latest time read of the types feeding its pattern, or
  of the events and results the pattern reads, has passed its deadline.
  Those times include the results the end of the input gives: a window it
  closes gives a result past the deadline, of any type the pattern reads,
  and the wait completes, dated at its deadline, before the pattern reads
  that result. A result before the deadline that the wait forbids cancels
  it, as on the clock, when the pattern reads it after the event that
  starts the wait. A wait whose deadline is later stays open, and holds
  nothing back.
- No `.watermark()` holds that back, on the stream that reads the pattern
  or on a stream above it: nothing comes after the end of the input.
- At the end of the input, each stream reads its inputs in time order: it
  reads a result only once every stream it reads, directly or through
  others, has given everything it will give before that result's time. The
  end takes the streams one after another, upstream first; each reads what
  the streams above give it in time order, closing before each result what
  it has due before that result's time, then closes what the end closes in
  it. So the streams below a pattern read its matches before any result
  dated after them, whatever path that result takes: the same stream, a
  window, a filter, a `.process()`, or a type the match has nothing to do
  with. A window below the pattern counts such a match with the results of
  its time.
- What the end of the input gives comes out in time order, and at one
  instant in the order the clock gives it: one close after another, the one
  due first before the others, upstream first among those due together, and
  what each gives breadth first through the streams below. The streams read
  it in that order too. What a stream sends through `.to()`, or does through
  `.process()`, with what it reads at the end happens as it reads, stream by
  stream, each in time order.
- The same fed one event at a time or in batches, and after a restore.

### Changed (breaking): what ended before an event comes before it

- An event moves the clock of its type, every window and absence the clocks
  have passed closes, in time order, then the streams read the event. Last, a
  wait that the event itself started behind the clocks completes, its
  deadline passed already. The order is the same in every program, whatever
  its other streams are, one event at a time and in batches. With an idle
  grace, what a quiet type held back comes after the event being read when
  the grace runs out.
- So what a window or an absence gives comes before the event that ended it,
  for the output and for a stream that reads both. In

  ```vpl
  stream Load = Login
      .window(10s)
      .aggregate(n: count())

  stream After = Load as l
      -> Login as x
      .within(1m)
      .emit(user: x.user, n: l.n)
  ```

  the login that ends a window pairs with its count. A rule that needs the
  first login after that one asks for it: `Load as l -> Login as x -> Login
  as y`.
- So a rule that reads what a window or an absence gives and the type that
  ends it can give other matches, and a call can give its results in another
  order: those of the windows and absences first, then those of the event.
- At one instant, a stream comes after those it reads, then in the order the
  program declares them: when several streams read one event, when a pass
  closes several, when several `timer()`s are due, and at the end of the
  input. Their names decide nothing.

### Changed (breaking): an absence waits for what feeds the type it forbids

- An absence (`-> NOT B within 4h`), and a closure that ends its pattern
  under `.longest()` or `.subsets()`, completes once every input type that
  can still bring what would cancel or extend it, its `.not()` clauses
  included, has passed its deadline: on the slowest clock of the input
  types feeding those steps, through any chain of streams. Each is held
  back as for a window below the same streams: by the `.watermark()` of a
  stream on the way, and by the length of a window whose events go on.
  Neither the type that starts the run nor a faster one decides it. An
  absence that follows a closure (`-> all B -> NOT C`) waits for the
  closure's type too, whose events the run still takes. A type that streams
  make counts as read once the input types feeding it are, whether or not a
  stream has given anything.
- So the same event passes a deadline whether the filter of what cancels the
  wait is in the step or in a stream that the step names. Below a `merge()`,
  an absence waits for the slowest source, and for one that has not been read
  yet, which the idle grace or the end of the input releases, as for a type
  not read yet. An absence of what another absence gives waits for the input
  types feeding that one, the type that starts its runs included.
- A step written in a stream, or a `.not()`, that names a stream which only
  filters reads that stream's source, and the `.watermark()` of that stream
  holds that type back for the stream that has the step: for its pattern,
  its windows and the streams below. Where several steps read one type so,
  the longest of them holds it.
- The matches that one clock completes come in the order of their
  deadlines, one key or several; those of one deadline by partition key,
  then in the order their runs started. The order is the same for an event,
  in a batch, at a tick, at the end of the input and after a restore.
- A program keeps a clock for each input type that a stream reads, and a
  snapshot holds those.
- With the trace on, what the clocks close leaves its entries as what an
  event gives does: the window or the pattern, the operators after it, and
  what the stream emits.
- `SaseEngine` alone (`varpulis-sase`) goes by its own clock, the latest
  time read of any type less its tolerance. A host that knows what feeds
  each type calls `follow_host_clock`, then says what its clock has passed
  (`complete_through`).

### Changed (breaking): a run waits for the types it needs

- A run that waits for a step ends once no event it still needs can come
  inside its `within`: once the clock of a type it waits for has passed its
  deadline. That clock is the one an absence waits for: the slowest of the
  input types feeding the step, through any chain of streams, less what the
  streams on the way hold back. The latest time read of another type alone
  does not end the run. It holds for each run at a step: in a plain sequence,
  an `and`, an `or`, a closure or a trend that a step follows, and before an
  absence.
- So the events of a source that lags behind those of the earlier steps find
  the runs that wait for them, and a rule over several sources can give
  matches it did not give. An event stamped past a run's deadline never joins
  it. A run still takes its events in the order they are read: "Timeout
  Handling", in the guide to sequences, lists the forms where a lag can change
  what it finds. A `.watermark()` is what covers events out of order inside one
  type.
- A pattern whose next step is rare keeps its runs longer, up to its maximum
  (10,000 for each key). There, the runs that wait past the latest time read
  make room for the new ones, an eighth of them at a time, the earliest
  deadlines first, so no start is refused for them. With `partition by`, a
  pattern keeps at most as many of those in all. A restored snapshot keeps
  them, and the first event after a restart ends those that are over by then.
- A step fed through a count or session window whose events go on goes by the
  latest time among the events that reach it: nothing bounds how far behind
  their sources those are dated. A snapshot keeps that time
  (`made_type_clocks`); one without it restores, and the type has no clock
  until its next event.
- `match_duration_ms`, and `match_rate` with it, run from the earliest event of
  the match to the latest, in whatever order an `and` took them. An event with
  no usable time between the first and the last does not count in them.
- `SaseEngine` alone (`varpulis-sase`) goes by its own clock here too. A host
  that knows the clock of each type calls `follow_step_clocks`, then gives
  them with each event (`process_shared_by`).
- A `Run` (`varpulis-sase`) keeps no room for what its pattern does not use:
  `and_state` is an `Option<Box<AndState>>` and `kleene_capture` an
  `Option<Box<KleeneCapture>>`.
- The runs of a pattern share the aliases of its steps (`varpulis-sase`): the
  `alias` of a `State`, of an `AndOption` and of a `StackEntry` is an
  `Option<Arc<str>>`, which `Run::push`, `push_at` and `push_at_kleene` take.

### Fixed: a snapshot of v0.11.0 restores the runs of its patterns

- A MessagePack snapshot (`binary-codec`) that v0.11.0 wrote restores with
  the runs of its patterns, as its JSON does. A run's checkpoint holds
  first the fields v0.11.0 writes, in its order, then the fields added
  since. A run in a MessagePack snapshot that an unreleased build wrote
  with its wall-clock deadline before its partition key is refused with an
  error: no release writes that layout.
- v0.11.0 runs every pattern on processing time, and its snapshot holds no
  deadline of a run. Each run it wrote restores with the deadline of the
  time mode it is restored on. On event time, the default, it gets the
  start, the deadline and the `within` of a run that read the same events:
  it starts at the event that opened it, or at the earliest event that an
  `and` opening the pattern took in that run, and ends one `within` later,
  the `within` the pattern's start gives a run, whether or not this
  program's conditions open a run on that event. A run that went through
  one alternative of an `or` is dated by that alternative, even when its
  first event opens a run in another one too. A pattern with no `within`
  gives the run its start alone. On processing time
  (`VARPULIS_SASE_TIME=processing`), it ends one `within` after the
  restore, as a run that starts then. A run written on one time mode and
  restored on the other gets its deadline in the same way, and a run whose
  snapshot holds the deadline of the mode it is restored on keeps it.
- An event of such a snapshot stamped outside the range of the engine's
  clocks (before 1677 or after 2262) restores marked `@time_unreadable`,
  at the latest time read of its type that the restored runs hold,
  whatever their pattern, else of any type they hold, else at the
  restore's time, and `times_unreadable` counts it, once however many
  runs hold it. Read live, such an event goes to the latest time the
  engine read of its type, else of any type, else to its arrival. The
  snapshot keeps none of those times, and the restore knows only the
  times its runs hold: where the time reading the event live uses is in
  no run, or a run holds a later one read after the event, the restore
  places the event elsewhere. A run it opened starts there and ends one
  `within` later, and a match it is part of carries the mark.
- A snapshot of v0.11.0 holds no clocks. The end of the input after its
  restore raises each absence whose deadline the latest time read of the
  events the pattern's restored runs hold has passed, as it does for one
  that the events fed since, or the results the end of the input gives,
  have passed.
- A run that a snapshot of v0.11.0 holds at the step before a negated
  step waits out the absence from the restore on, as a run that takes
  that step does: it raises its alert at its deadline, and the forbidden
  event ends it. v0.11.0 does not watch a negated step: a forbidden event
  that comes before the snapshot does not end the run, which raises its
  alert all the same.

### Added: a count of the statements that decide without a value

- `LossCounters::statements_without_value`, which `Program::losses`
  reports with the others and the playground shows, counts each time a
  statement of a function body, a `.process()` function's included,
  decides on a value it lacks:
  - an `if` or `elif` condition that does not hold for want of a value,
    read as a `.where()` reads it (not `true` or `false`, or `false`
    because a part of an `and` or an `or` has none): the next branch
    runs;
  - a `while` condition the same way: the loop stops;
  - a `for` over a range whose bound has no value as an integer, or over
    a value that is not a list, a map or an integer: it runs no pass;
  - a `:=` whose value has none: the variable keeps its value;
  - a `var`, a `let` or a `const` whose value has none in a function
    body, or a `var` or a `let` in a lambda's block: the name keeps what
    it held (a parameter of that name, what an earlier pass of a loop gave
    it) or, holding nothing, reads the event's field of that name.
- Each statement counts each time it decides so, in the stream whose
  operator called the function, whatever that operator is, as
  `values_left_out` counts: `for i in 0..3:` around `if level > i:`
  counts three on an event without `level`. The count covers the
  statements a stream's operators run: one that runs as the program loads,
  in a function that a top-level `var`, `let` or `:=` calls, counts
  nowhere. An argument without a value reaches a function as `null`, so a
  condition on that parameter counts. A `return` of an expression without
  a value counts where the call's value goes, and a statement whose
  evaluation was cut counts in `calls_cut` alone. The count changes no
  result.
- `LossCounters` is `#[non_exhaustive]`: the field adds to it without
  breaking a host, and a host that takes the kinds from
  `LossCounters::iter()` reports this one as it is. The `Losses` that
  `varpulis-engine-wasm` gives the playground has the field too.

### Fixed: a count window's result carries the time of the event that filled it

- The result of an `.aggregate()` over a count window, plain, sliding or
  per key, carries the time of the event that filled the window, whatever
  events reach the `.aggregate()` through a filter between the two. A
  window whose events the filter all drops gives no result. The streams
  below take the result at that time, fed one event at a time as in a
  batch.

### Fixed: a window in the stream of a pattern reads its matches as a window below it does

- A count window takes the matches of its stream's pattern one at a time,
  those that come at once too, as the ones a single event completes, or
  the absences a single moment completes. Each result is of the events of
  one window, and carries the time of the last. So it takes what a
  `.process()` before it emits. Expect more results from a stream that has
  one.
- A time window waits for the matches its stream's pattern holds back until
  a type the pattern waits for is read, as the forbidden type of an
  absence, and takes each of them. Expect more results there too.

### Fixed: a `.pattern()` matcher decides on the events of its window

- A `.pattern(name: events => condition)` after a time window, tumbling,
  sliding or session, per key or not, reads the window's events as one list
  when the window closes, and lets them through or drops them together, as
  it does after a count window. Expect fewer events from a stream that has
  one after a time window: those of the windows its condition holds for.
- With no window before it in its stream, it sees each event alone, the
  matches that come at once from a pattern too.

### Changed (breaking): what a `.process()` gives carries the type its function emits

- An event that an `emit X(...)` statement makes in a function a
  `.process()` calls is an `X` event wherever it goes, fed one event at a
  time or in batches. The streams that read `X` get it, the output and a
  `.to()` written after the `.process()` see `X` under `event_type`, and
  `Program` gives it in an `Emit` whose `stream` is the stream's name. The
  output of the WASM build names the stream under `stream` and the type
  under `event_type`. It keeps that type until an operator after the
  `.process()` builds other events: `.emit()` and `.aggregate()` give
  events under the stream's name, `.emit as T()` events of type `T`.
- The load works out the types each stream's results carry: for a
  `.process()` stream, every type an `emit` may make in a function its
  call reaches, directly or through other functions. A stream that reads
  a `.process()` stream by its name, when its results do not carry that
  name, is refused (E043), and the message names the types to read.
  Read them (`stream R = X`, or `merge(X, Y)` for several), or end the
  `.process()` stream with `.emit(...)` to give its results under its
  name. A stream that reads it in a `merge()`, a `join()`, a sequence, a
  `.not()` or a named pattern is told which types to read there. A
  `.process()` whose functions emit nothing gives no event, and a stream
  that reads it by its name is refused too.
- Two streams whose functions may emit one type are refused (E043), and
  so is a type a function emits that is another stream's name: an event
  is told apart by its type. Read what both streams read in one stream,
  with `merge()`, and call `.process()` there once, or end one of them
  with `.emit(...)`.
- A type a function emits, or an `.emit as` names, that is a named
  pattern's name is refused (E043): a stream that reads that name reads
  the pattern. Give the type or the pattern another name.
- Streams that read each other in a circle through a function's `emit`
  are refused (E042): `stream S = X.process(f(n))`, where `f` emits `X`,
  reads its own events.
- A host or a sink's consumer finds the results of a `.process()` stream
  under the types its functions emit, unless an operator after the
  `.process()` builds other events: `.emit()` and `.aggregate()` give
  them the stream's name, `.emit as T()` the type `T`.
  `Program` gives them in an `Emit` whose `stream` is the stream's name,
  whether a stream reads them or not, and a Vejas detect unit publishes
  them on `<root>.detect.<unit>.<stream>` when neither the `.to()` nor its
  connector names a topic.
  A consumer that took them under the type a function emits there takes
  them under the stream's name.
- A stream may read a type a function emits without an `event`
  declaration for it (E033).

### Fixed: a stream's results carry one type, read or not, and reach its `.to()` sink

- Within each host, a stream's results carry one type whether a stream reads
  them or not, with a `.to()` or without. A stream with a `.to()` or a
  `.process()` and no `.emit()`, as `stream S = T.where(n > 0).to(Out)` and
  `stream S = T.process(f(n)).window(2).aggregate(c: count())` are, gives
  its results under its name in `Program` and its hosts
  (`varpulis simulate`, a Vejas detect unit) and in the WASM build, unless
  they are the events a function made, which carry the types their `emit`
  names. `Program` hands them to the stream's `.to()` sink. The engine names
  them on a copy of each event such a stream passes on, as it does for a
  stream that another stream reads, and a copy past the bytes its input
  event has left is not made: the result goes no further and counts in
  `calls_cut`.
- A host that took the results of such a stream no stream read under
  another type, `T` for the first stream above or `AggregationResult` for
  the second, in `Emit::stream` or the subject of a Vejas detect unit,
  takes them under the stream's name.

### Changed (breaking): a lambda's block holds declarations, then one expression

A lambda's body in braces holds `let` and `var` declarations, then the
expression that gives the lambda's value. The lambda runs each
declaration, then the expression:

```vpl
prices.map(p => {
    let cut = p * 0.1
    p - cut
})
```

Anything else in the block is refused by the parser, so by `varpulis
check`, `Program::compile`, the load and the playground, at the line and
column where the first of them starts, ahead of an error inside it: a
`const`, a `:=`, an `if` block, a `for` or `while` loop, `return`,
`break`, `continue`, `emit`, a declaration (`fn`, `stream`, `event`,
`type`, `pattern`, `connector`, `context`, `config`, `import`), and an
expression before the last. A block that does not end with an expression
is refused on its closing brace, and so is `x => {}`: braces right after
`=>` hold a block, unless they hold a map's entries, as in
`x => { "a": 1 }`. A program that wrote one of them writes instead:

- `let` for a `const`;
- a `let` that names the value of an expression before the last;
- an `if` expression, `if c then x else y`, for a choice between values;
- the value itself, last in the block, for a `return` at its end;
- for the other statements, a `fn` that the lambda calls, and for an
  `emit`, a `fn` that a `.process()` calls;
- the declarations at the top level of the program;
- `x => null` for `x => {}`, or `x => ({})` for an empty map.

### Fixed: the first event past a lone closure's `within` opens the next run

- A pattern that is one closure, without a trend (`all A as a within 5s`),
  has one run at a time per partition. The first event past the run's
  `within` opens the next one, also while the run stays open for events
  that come late: under a `.watermark()`, or while another type the pattern
  waits for (`.not(B)`) lags. So the pattern gives the same matches with a
  watermark as without, for events in time order. Expect more matches from
  such a pattern.
- An event that comes late, stamped before the open run's first event and
  past the one before it, opens a run of its own.

### Fixed: a trend has one run per group, from the last event before its rise

- A trend (`.increasing()`, `.decreasing()`, a `where` that reads the
  closure's own alias) has one run per group: it starts at the last event
  before the trend's first point, and while the trend lasts an event that
  does not continue it opens no other run. Under `.longest()`, a trend's
  default, each trend gives one match.
- A trend's group is its partition (`.partition_by()`), its run of the
  steps before the anchor step, and its keys: each field or field path
  that a part of the top-level `and` of its condition compares with `==`
  to the same field or path of the closure's own alias, of the anchor or
  of a step before it (`sensor_id == first.sensor_id`,
  `meta.site == first.meta.site`, either side). A key inside a function,
  under `or` or `not`, between two different fields or paths, or reached
  through a place in a list (`tags[0]`) makes no group: it is a condition like
  any other.
- At most one run per group is past its anchor step, waiting for the
  trend's first point or in the trend. Runs inside the anchor step and in
  the steps before it follow the selection and its bounds, as in a
  pattern without a trend.
- Until the trend's first point, the base moves where the anchor step
  completes: at the step, at either alternative of an `or`, at the second
  half of an `and`, or at the last step of a sequence inside them. An
  event that completes it for a run of the group, and that the trend does
  not take as its first point, becomes the base, whatever part of the
  condition refuses it; an event that only starts a part of the anchor
  step, or that the anchor's own condition refuses, moves no base. Over
  readings 10, 9, 8, 9, 12, then 11, `TempReading as first -> all
  TempReading.increasing(temperature) as rising` gives one match, at the
  11: `first` is the 8, `rising` the 9 and the 12. A drop after the rise,
  `-> TempReading where temperature < first.temperature`, is measured from
  the 8, not from the 10. At the pattern's first step, the run that
  completes the anchor step takes the place of the group's waiting run,
  and when several do at one event, the one opened last stays. Past it,
  the waiting run takes the new base in place when the anchor step is one
  step or an `or` of single steps, and keeps its earlier steps and its
  `within`; an anchor step that is an `and`, or holds a sequence, keeps
  the event that completed it first. In a pattern that starts with a
  trend and has a step after it, the trend's first event is the last one
  before its rise.
- While a trend lasts, an event of its type and group that does not
  continue it ends a trend that ends the pattern, and opens the next run,
  under `.stnm()` as under the default. In a trend followed by another
  step, an event of its group that the next step does not take is a dip,
  and opens no run in the group. A run of the group that completes the
  anchor step while the trend lasts leaves.
- An event of the trend's type that its condition does not take and that
  lacks a value the trend compares through the closure's own alias, or
  holds `null` there, and, on the events' time, an event stamped before the
  latest event of its group's run, open no run in a group that has one,
  and leave the trend and its base as they are. An event the condition
  takes is in the trend, whatever it lacks.
- An event stamped past the `within` of its group's run ends the run as
  the clock would: a trend that ends the pattern gives its match, dated at
  the end of the `within`; a run waiting for its trend, or a trend
  followed by a step, is dropped and counted as expired. The event may
  then open the group's next run.
- Each event passes every run of its partition: without `.partition_by()`,
  the run of every group, so the cost of an event grows with the groups.
  The engine tells the run of another group apart by a hash of its keys,
  without reading the trend's condition, when the keys compare a field with
  the same field of an earlier event, the event's side first
  (`sensor_id == first.sensor_id`), and no other `==` with an earlier event
  is written before them. `.partition_by()` on the key's field routes each
  event to its group's run when every event the pattern reads carries that
  field: it is the way to have many groups.
- `varpulis_sase::Run` has a `fingerprint`, the hash of the run's keys,
  which the engine fills: `Fingerprint::default()` in a run built by hand.
  `Run::new_with_event_time` and `with_event_time_deadline`, which nothing
  calls, are gone.
- A trend's match that goes out whole, by `.print()` or by a `.to()`
  without an `.emit()`, may list its fields in another order. No order is
  promised there; the fields of an `.emit()` keep the order it names them
  in.
- An event that starts a pattern ahead of its trend's anchor, the `Start` of
  `Start -> TempReading as first -> all TempReading.increasing(temperature)
  as rising`, opens a run whatever runs are open, as under the default
  selection: each such run is a group of its own.
- `SaseEngine::process`, `process_with_result` and `process_instrumented`
  give the same matches: they open runs by these rules, with the predicate
  index or without, on the events' time or the clock's, and after a
  restore. A closure that starts and ends the pattern without a trend keeps
  one run per partition on each of them.
- A snapshot taken before this version restores its runs as they were; the
  runs opened after the restore follow these rules.

### Changed (breaking): a line that would continue the statement above it is refused

A line that starts with `(`, `[` or `-`, outside the brackets its
statement opened, is refused by the parser, so by `varpulis check`,
`Program::compile`, the load and the playground, at the line and column
where it starts, when:

- it is indented no further than the line where its statement starts,
  and the grammar reads it as a call, an index or a subtraction on the
  expression above it, as `-fees` here, or as another part the statement
  could end without, such as `timer`'s duration or a `return`'s value;
- or it is in the body of a declaration loop and its statement starts
  outside the body's copy for that value, above the `for` line for one.

```vpl
fn net(gross: float, fees: float) -> float:
    let net = gross
    -fees
    return net
```

The line's first code decides, past a comment that starts the line, and a
loop's variable counts as its value. A line is indented further when it
starts with the same blanks as its statement's line, then more; when the
two lines' blanks mix tabs and spaces, neither starting with the other's,
the line is refused, and the message says so.

A program with such a line writes instead:

- the line indented further than the line where its statement starts, to
  continue the statement;
- to start a statement with a value: a `let`; in a `fn`, `return` too;
  in a `fn` or a lambda's block, also the expression written so that it
  does not start with the sign. At the top level, a `let` is the form.

A line its statement cannot end without, after `=`, an operator or a
keyword such as `and`, goes on at any indentation, and so does a line
inside a bracket the statement opened.

### Fixed: a stream takes each result of its own context's streams once

- A context does not send a stream's results back into itself: its engine
  gives them to the streams of the context. A stream that reads a stream
  of its own context takes each of its results once, as in an engine
  without contexts: the result of each event, of a window the clock
  closes, of a session the periodic sweep closes. A stream read in its own
  context and in another takes each result once in each, whichever of the
  two comes first in the program.

### Changed (breaking): results that change, in windows

What a program gave before, and what it gives now, as the docs say. Every
time window, tumbling, sliding or session, partitioned or not, holds its
events in time order and closes once its stream's clock reaches its end.
It is the same window in every build.

- A sliding time window gave a result when one of its events arrived, from
  the events of the size before it, and skipped the slides no event
  reached: `.window(5s, sliding: 2s)` over events at 0, 2.5, 3, 3.5 and
  4 s gave 1 and 2, never the five together. Now its windows start at the
  first event, a slide apart, and each gives its result once the clock
  passes its end: 5, 4, then 1. A batch gave other results than its
  events one by one; now the same when they come in time order. The
  by-example program `07_sliding_window` gives four windows: the last
  closes at the end of the input.
- A slide longer than its window is refused at load (E013): the events
  between two windows were in none.
- A window over two types closed on the next event it received:
  `merge(A, B).window(5s)` over B at 0 s, A at 1 s, A at 6 s, B at 3 s,
  A at 7 s and B at 8 s gave 2 and 4. Now it waits for the slower type's
  clock: 3 and 3.
- A window that reads another stream closed on its own events. Now it
  closes on the clock too, kept behind the stream above by what that stream
  may still give: a window there that feeds an `.aggregate()` holds it by
  its `.watermark()` only, and a tumbling or sliding window whose events go
  on by its length too (above, "a window's result carries its window's
  last instant"). So a window over a window keeps each result, however the
  input is cut. Below a pattern whose absences wait for a type not read
  yet, a window waits for the pattern's earliest open deadline. Below a
  join, it closes on the clocks of the join's sources (see the joins
  below).
- A late event went into the window open when it came (a tumbling window
  without `.watermark()`), into the open session, whose next gap it
  measured (a session window without it), or into a session of its own (a
  `.watermark()` session window). Now every time window files an event
  where its time puts it, and drops one that comes after its window has
  given its result, counted in `late_events`. An event that bridges the
  gap of two sessions joins them.
- An event stamped before a stream's clock less its `.allowed_lateness()`
  was dropped for every stream of every type, judged on the slowest clock
  of all the types read: a filter on the same type lost it, and so did the
  streams of a type that no such stream reads. Now only the stream that
  declares the lateness drops it, judged on its own clock, the slowest of
  the types feeding it; the other streams read it. Each stream that drops
  an event counts it in `late_events`.
- `.allowed_lateness()` on a stream that reads another stream was never
  applied: such a stream reads no input event. It is refused at load
  (E024).
- A reload kept the old declaration of a stream that had as many
  operators in the new program: a window resized from 5 s to 10 s, a
  changed `.where()` or a named pattern changed under the same name ran as
  before. Now a stream keeps its state when the new program declares it
  the same, its named pattern included, or changes only the `.emit()` that
  shapes its output, which it then takes. Any other change runs it as
  declared, from an empty state: `ReloadReport::state_reset` lists it, and
  when it held a window, a pattern, a join or a trend aggregate,
  a warning names it and `LossCounters::streams_reset` counts
  it. A reload also reads the `.allowed_lateness()` the new program
  declares.
- With `.watermark()`, the tumbling window after one the watermark closed
  started at the watermark's time. Now it starts at its earliest event,
  as without.
- With `varpulis-runtime`'s `arrow` feature (in its defaults, so on in any
  build of the whole workspace), a tumbling time window was a bin on the
  epoch, and a snapshot did not keep it: `.window(4500ms)` over events 3 s
  and 5 s after a multiple of 4.5 s gave two results. The columnar window
  is gone, with `WindowedColumnarAggregateState`: every build gives the
  documented window, one result here, at the same times. The columnar
  aggregate functions stay.
- With the `arrow` feature, an aggregate over a count window of 32 events
  or more read each field with the type of the first event of its type ever
  seen: an int there turned the floats after it into nulls, left out of
  `sum`, `avg`, `min` and `max` (`sum(x)` over 1 then thirty-nine 1.5 gave
  1.0, not 59.5), and a first event without the field, or with a string,
  left every value out (`sum(x)` over thirty-nine 2 gave 0.0, not 78.0). A
  key column did the same to the keys, and merged them. Such a batch now
  takes the row path, in a count window and in a time window alike: the
  same result in every build.
- A snapshot did not keep a sliding window: restored, a count window never
  emitted and a time window lost what it held. Now it keeps them, and each
  time window's clock.
- A stream with no `.emit()`, `.to()` or `.process()` sent to the output
  the windows still open at the end of the input, and none of the others:
  four windows, one result out. Now it sends none, at any close; the
  streams that read it get them all.
- A join without a time window kept each side's events a minute, whatever
  the program said, and read no count, slide or session gap. A join now
  takes `.window(<duration>)` only, and is refused at load without it
  (E013).
- `EngineBuilder::plan_checkpointing` does nothing: every window is
  checkpointed.
- Partition keys were compared as text in windows, count windows,
  partitioned aggregates and joins: `7` and `"7"` shared a window, and
  joined, as did `true` and `"true"` or `null` and `"null"`, and an event
  without the key went to a `"default"` partition, with the events whose
  key was the string `"default"`. Now two keys are one when `==` calls
  them equal, as in patterns: `7` and `7.0` are one key, `7` and `"7"`
  two. An event without the key joins no window and no join, and counts in
  `filters_without_value`. Past 2^53, an int key and a float key are one
  only as the same number (operators.md). Results that close
  together come by key, numbers by value then strings, and so do a
  partitioned aggregate's results (they came in no set order).
  `varpulis_core::PartitionKey` keys patterns, windows, aggregates and
  joins alike, with no text built per event. The partitioned windows'
  `close_through` and `check_expired`, and
  `PartitionedAggregatorState::apply`, give it where they gave the key's
  text; `Value::to_partition_key` is deprecated. A snapshot written before
  restores: a window's partition takes the key of its first event, a
  join's event the key of its own field, and the events filed under
  `"default"` without the key are dropped and counted.
- A partitioned aggregate's result did not carry its key:
  `.partition_by(symbol) ... .aggregate(...) .emit(symbol: symbol)`, as
  builtins.md writes it, emitted no `symbol`. The result now carries the
  key under the key field's name, and in `_partition` with its type (it
  was always a string there, `"7"` for 7). The key comes out as its value,
  `7.0` as `7` since the two are one key; an aggregate of the key field's
  name takes its place, so `k: last(k)` gives the event's own `7.0`.
- A partitioned session window took an event within the gap of a session
  its key had given, once another key had moved the clock past that
  session and an event out of order had opened a new one: with a gap of
  4 s, `u` at 16 s, `v` at 25 s, `u` at 21 s and `u` at 19 s gave `u` a
  second session of two events. The event at 19 s is dropped and counted
  in `late_events`, as without `.partition_by()`. The key is kept a gap
  longer for it: a key whose sessions have all given their result is
  forgotten once the clock is more than three gaps past the last event of
  its last session.
- A key's session window takes no event stamped more than two gaps before
  the clock at which it opened, by the key's first event or by its first
  event after the key was forgotten: such an event is late. One event out
  of order cannot reach that far and join a session. A chain of them
  could, and did so in silence: with a gap of 4 s, `u` at 16 s, `v` at
  30 s, then `u` at 26, 23 and 19 s gave `u` a session of three events,
  the one at 19 s within the gap of `u`'s first session, and nothing
  late. It is late now, and so is the end of a chain that reaches no
  session the key gave, which joined before. Without `.partition_by()`,
  nothing is forgotten and nothing changes (windows-aggregations.md, When
  windows close).
- A window size given by a constant whose name starts with `session`,
  `.window(session_len)`, made a session window of that gap, and dropped a
  `sliding:` after it. It is the window of that size, as with any other
  name; a session window is `.window(session: d)`.

### Changed (breaking): results that change, in expressions

- `x * 0` was 0 whatever `x` was, and `x * 1`, `x + 0`, `x - 0` and
  `x / 1` were `x`: the program was simplified when it loaded. A field the
  event does not carry, a string or a bool has no value there, so
  `.where(x <= y * 0)` no longer passes an event without `y`, `s * 1` on a
  string has no value, and a float times 0 is the float 0.0. Two literals
  are still computed at load.
- `check` and the load panicked on `(-9223372036854775807 - 1) / -1`, and
  on the same `% -1`, a quotient no int holds. It is left as written, and
  has no value at run time.
- The bit operators `&`, `|`, `^`, `~`, `<<` and `>>` have a value on
  integers. They had none, so a `.where()` that used one dropped every
  event and an `.emit()` left the field out, and `>>` was read as `<<`. A
  shift by a count outside 0 to 63, a `<<` that would push a bit past the
  top (`3 << 62`: `a << b` is `a * 2 ** b`, exact as `*`), or a bit
  operator on a float, has no value.
- `x is null` holds when `x` is null or the event does not carry it, and
  `x is not null` (new) is its negation. `is` had no value: a `.where()`
  that used it dropped every event, and so did a step's `where`.
- `-x ** 2` is `-(x ** 2)`, as the precedence table says; it was
  `(-x) ** 2`. `**` groups to the right.
- An integer to a negative power is a float: `2 ** -1` is 0.5, it was 0.
- Integer arithmetic is exact or has no value: `+`, `-`, `*` and `**` past
  the 64-bit integers, `-` and `abs()` of the least integer. On a field,
  `**` went through a float: it lost the digits past 2^53 and stopped at
  the largest integer (`x ** 53` was 9223372036854775807 for an `x` of 3),
  and `-x` and `abs(x)` of the least integer panicked in a debug build.
  Two integers with an exponent from 0 up give an integer. `pow(a, b)` is
  `a ** b`. On literals, `+`, `-`, `*` and `**` wrapped (E062 above).
- `in`, `not in` and `contains()` compare as `==` does: `x in [3.0]` holds
  for `x = 3`. It was false.
- `round(x, n)` keeps `n` decimals, `n` from 0 to 15, as a float; it
  ignored `n`. `round(x)`, `floor(x)`, `ceil(x)` and `to_int(x)` have no
  value for a NaN, an infinity or a float past the integers, which they
  made 0 or the nearest end.
- `if c then a else b` has no value when `c` is not `true` or `false`, as
  a `.where()` has none for it: the `.emit()` leaves the field out and
  counts it in `values_left_out`. A `c` that was `null` or a number took
  `else`. A `c` with no value (a field the event does not carry, a
  division by zero) gave the `if` none already, and still does.
- `to_string()` and `join()` write a string as it is (they quoted it);
  `len()` and `substring()` count characters, where `len("hé")` was 3 and
  `substring()` failed on a character of more than one byte.
- `to_string()` of a timestamp writes no `@`: `"2026-01-23T10:00:00Z"`,
  where it wrote `"@2026-01-23T10:00:00Z"`. `to_string()` of a duration is
  exact, `"90s"` and `"1500ms"`, where it kept the largest whole unit,
  `"1m"` and `"1s"`.
- `min(a, b)` and `max(a, b)` of two integers are an integer, and have no
  value when one side is a NaN. An array literal with an element that has
  no value has none: `[zz, 1]` had one item.
- A duration plus a duration, or a duration times or divided by a number,
  is computed in an `.emit()` or a `.where()` as at load: `1s + 500ms` had
  no value there.
- On a stream with no `->`, the source's alias names its event:
  `A as a .where(a.x > 5)` reads `x`. It never passed, and `.emit(x: a.x)`
  left the field out. When the event also carries a field named like the
  alias, `a.b` reads the event's `b`, not the `b` of that field: with
  `A as a .emit(v: a.b)` and the event `{"a": {"b": 1}, "b": 2}`, `v` was
  1 and is 2. A lambda parameter named like a field read through the
  alias does not take that read: in `[1, 2].map(x => a.x + x)`, `a.x` is
  the event's `x`.
- A constant is read in a function's body, in the branches of a
  `merge(...)` and in every operator, as elsewhere. Each read a field of
  that name, which had no value: a merge branch `.where(x > T)` dropped
  every event. A function's parameter, or a name its body assigns, hides
  the constant.
- A comment between the words of `not in` or `is not` with no space
  around it, `k not/* deny */in ["u", "v"]`, made the test `==`. It is
  `not in`.

### Changed (breaking): joins are read as the engine runs them, or refused

What a join reads, the validator and the engine now read alike, and each
form below is refused at load (E016), with the form that works:

- **The documented inline form**, `join(stream Left = LeftEvent, stream
  Right = RightEvent.on(Left.key == Right.key))`, gave nothing: the engine
  never read the name `Left`, so `Left.key` keyed nothing and `Left.n` had
  no value; a clause's own `.on()` was read for one side at most, and
  `RightEvent.on(order_id)` not at all. Write
  `join(LeftEvent, RightEvent).on(LeftEvent.key == RightEvent.key)`, or
  declare `stream Left = LeftEvent` above the join and write
  `join(Left, Right).on(Left.key == Right.key)`. The result gives each field
  under its source: `LeftEvent.n`.
- **`.on()` is equalities between a field of two sources**, joined by `and`,
  each source with one field and every source linked:
  `.on(A.k == B.k and B.k == C.k)`. The engine kept the last field written
  for a source (`.on(A.a == B.a and A.b == B.b)` joined on `b` alone),
  dropped every other term (`or`, `A.n > B.n`, `A.n == B.n + 1`, a
  constant), matched two unlinked groups on one value, and keyed a join
  with no `.on()` by a field named `symbol`. A condition on a match goes in
  a `.where()` after the join.
- **A source with no key** joined on the first of `symbol`, `key`, `id`,
  `user_id` and `order_id` its event carried. Every source now has the key
  `.on()` names, and nothing is guessed.
- **Two sources that read one event type with no operator**,
  `join(A, B)` over `stream A = Login` and `stream B = Login`, or
  `join(Login, Login)`, never matched: the engine gave each `Login` to one
  source only. To correlate two logins, write a sequence:
  `Login as a -> Login as b .where(a.user == b.user).within(10m)`.
- **On a join, `.aggregate()`** aggregated each match alone: the join's
  `.window()` keeps the sources' events for matching, and no window
  gathered the matches. `.print()`, `.log()` and `.pattern()`
  were skipped, and `.partition_by()` turned the join's
  `.window()` into a window that gathered its matches by partition. To
  aggregate the matches, read the join from a stream with a time window:
  `stream Totals = Matches.window(5m).aggregate(n: count())`.
- **`.on()` on a stream that is no join** was dropped.

A time window that reads a join's results closes once the clocks of the
join's sources pass its end. Since the windows change above (#330, on main
since ae0300c) it also waited for the join's own `.window()`, read as a time
window: with `join(...).window(1m)`, a window below it closed a minute late,
and on an input shorter than that, only at its end. Before it, such a window
closed only when a later match reached it. A join dates each match at the
latest event of its pair, and its `.window()`, how long it keeps the sources'
events, now holds nothing back.

`x == null`, `null == x` and `x != null` are refused (E064). For an event
that does not carry `x` they have no value, and a `.where()` dropped the
event: an outer join leaves out every field of an unmatched side but its
key, so `.where(Payment.status == null)` kept no unpaid order. Rewrite
`x == null` as `x is null`, and `x != null` as `x is not null`.

A source that `.on()` names by the event type its stream reads is read by
that name in the result too. With `stream Payments = Payment.where(...)` and
`.on(Order.id == Payment.order_id)`, `Payment.amount` gave nothing, since
the stream's results reach the join under its name; it now gives what
`Payments.amount` gives. An outer join's unmatched side has its key `null`
under both names. With a source that has no operator, read by its event
type, that key was left out of an unmatched row; an `.emit()` now writes it
as `null`. A source takes that name where `.on()` takes it for that source
alone: when no source is named so and no other source reads the type.
Where two sources read the type, a field read by its name after the join,
`.emit(t: Payment.amount)`, is refused as `.on()` refuses it (E016): it gave
the fields of the source with no operator, or nothing and counted it.

The join pages describe what the engine does: an outer join emits an
unmatched event at once, with the other side's key `null` and none of its
other fields, and again when its match arrives; the events no other event
follows are an absence, `A as a -> NOT B where k == a.k within 5m`.

### Changed (breaking): aggregates give null for no number, and count what they skip

- **`sum(x)` over no number is `null`**, as `avg`, `min` and `max` are. It
  was 0.0, so `.aggregate(s: sum(zz)).where(s < 1)` held on every window.
  An event without the field, or with it `null`, is passed over by the
  numeric aggregates, as `count(x)` passes it over. One where it holds
  something other than a number (a string, a bool, NaN) is skipped and
  counted in `values_left_out`, once by each aggregate that skips it: they
  skipped it without a word, and a NaN made `stddev` and `ema` NaN.
  `sum(b.x)` and the others over a closure's alias skip and count the same
  values. With no number to read they have no value, where a window's
  `sum` is `null`: an `.emit()` leaves the field out and counts it. A
  window large enough for the columnar path takes the row path when it
  holds such a value, so that it is counted.
- **`first(x)` and `last(x)` over a NaN** leave the field out of the
  result and count it in `values_left_out`, as every aggregate whose value
  is NaN does. It was written as `null`.
- **A `.having()` whose condition has no value** drops the result and
  counts it in `filters_without_value`, as a `.where()` does. With `sum`
  now `null` over no number, `.having(s < 1)` drops such a window, which
  it let through with 0.0.
- **Arithmetic between aggregates** computes as the evaluator does: two
  integers give an integer, `/` truncating, and a division by zero, an
  integer past 64 bits or a `null` side has no value. Such a field is left
  out of the result and counted in `values_left_out`. `count() /
  count_distinct(k)` over no `k` was 0, a division by a float zero NaN, and
  an integer sum past 64 bits wrapped. A division by a literal zero in an
  aggregate, `sum(x) / 0`, is refused at load (E062).
- **An aggregate's expression calls the program's functions**, declared
  above or below the stream. `max(sq(x))` with `fn sq` was `null` on every
  window: the expression was evaluated with no function. A call in it cut
  short counts in `calls_cut`.
- **`count_distinct(b.x)`, `stddev(b.x)`, `median(b.x)`, the percentiles
  and `ema(b.x, n)`** over a closure's alias give the window aggregate of
  that name over the events the alias took. They had no value, and the
  `.emit()` left their field out. `collect(b.x)` counts in
  `values_left_out` each event it leaves out of its list for want of `x`.
  A `.where()` after the sequence counts them as an `.emit()` does.

### Changed (breaking): lateness on a join's sources

- `.watermark()` and `.allowed_lateness()` on a join's source with no
  operator, `stream O = Order.watermark(out_of_order: 10s)`, are refused at
  load (E024): the join reads such a source by its event type, so they did
  not reach it. Written on the join, they apply.
- E024 accepts `.allowed_lateness()` on a join, and on a sequence step
  naming a stream that only partitions, or partitions and filters: the
  engine reads the event type there and drops a late event of it. It
  refused them, and its hint led to a stream whose lateness did
  not apply. A `.partition_by()` that nothing after it reads is a setting,
  as `.watermark()` is.

### Added: a time the host gives with a payload

- `Program::feed_json_with_time(default_event_type, json, hint)` feeds a
  payload as `feed_json` does, with a time the host knows for it, such as
  when the log that carried it wrote it (`TimeHint`, re-exported with
  `TimeTaken`; both `#[non_exhaustive]`, as the engine's other public
  enums are). `TimeHint::Fallback(t)` comes after the payload's time
  fields. An event with no time field takes `t` instead of its arrival
  time, so a backlog read after an outage keeps its order and spacing. An
  event whose time fields hold none in an accepted form takes `t` too, and
  has no `@time_unreadable` mark. A payload that comes in with
  `@time_unreadable: true` keeps the mark: the time a log wrote an
  engine's output says nothing of when the event happened.
  `TimeHint::Override(t)` is the event's time whatever its fields hold:
  they are not read for a time, and an `@time_unreadable: true` on input is
  dropped. A hint outside years 1677 to 2262 is ignored. `feed_json` is
  unchanged.
- A new loss counter, `times_unreadable_replaced`, counts the events whose
  time fields held no time in an accepted form and that took a fallback
  time. They have a usable time, so `times_unreadable` does not count them;
  their fields still need fixing. `LossCounters::iter()` gives it with the
  other kinds.
- The decoder weighs the hint with the time fields in the same pass
  (`EventDecoder::decode_with_time`, `event_time::take_time`), so the
  payload is still read once. With any hint, a payload costs what it costs
  through `feed_json`, within the noise of the measure (`hint_cost_probe`
  in `crates/varpulis-engine/tests/time_hint.rs`).

### Fixed: an output names its `event_type` once

An `.emit()` that names an `event_type` field, as the SIEM labs' alerts do
(`.emit(event_type: "SigmaAlert", ...)`), was published with two
`event_type` keys: the stream's name, then the field. A reader that keeps
the last key saw the field, one that keeps the first saw the stream's
name, and a strict reader refused the document. The payload now has one
`event_type`, in its place: the field's value, written as it is, or the
stream's name when the emit names none. `.emit as T()` is the same, with
`T` for the stream's name. Inside the engine the event keeps its type, the
stream's name or `T`: the streams that read it read it by that type, and
`Emit::event` carries it. This is the payload of the file and HTTP sinks
and of `Emit::to_payload` and `Emit::to_json`.

### Fixed: `.enrich()` reads what the program declares

- A connector declared below the stream that enriches from it is read. The
  stream had no provider, and every event went on without its lookup, with
  one warning in the log at load.
- `fallback:` is the literal written. It was `null` whatever the program
  wrote: the parser read the literal as a name.
- `check` names `http`, the one connector type `.enrich()` reads, and
  refuses `database` and `redis` (E032): it offered them, and the load then
  refused them.

### Added: a host in one file

- `crates/varpulis-engine/examples/host.rs` loads a program, feeds it, moves
  its clocks and carries its state over a restart, driven by lines of JSON:
  `cargo run -p varpulis-engine --example host < steps.jsonl`.

### Added: each kind of loss, by name

- `LossCounters::iter()` gives every kind of loss under its field's name,
  zeros included, so that a host reports each one without a list of its
  own. `LossCounters::zip_with()` combines two counters kind by kind.

### Added: a count of the values left out

- `LossCounters::values_left_out`, which `Program::losses` reports with
  the others and the playground shows: each field an `.emit()`, a
  `.select()` or an `emit` statement left out because its expression had
  no value (a field the event does not carry, a division by zero, an
  integer past 64 bits, a call that fails, an `if` whose condition has
  none), and each event an aggregate skipped because the expression it
  aggregates had none. Such a field was left out, and such an event
  skipped, in silence: `max(x ** 2)` over 3, 5000000000 and 4 is 16, and
  now says that it left one value out. It counts at each operator, so one
  event can count at several: at a `.select()` and the `.emit()` that
  reads its field again, or at each sliding window that holds it.

### Fixed: the editor offers what `check` accepts

- The language server no longer offers `.order_by()` (E090),
  `.window(tumbling(5m))`, `sliding(...)` and `session_window(...)` (E061),
  `.aggregate({ ... })` (did not parse), or a join as a method (did not
  parse) or without a time window (E013). It offers `.window(5m)`,
  `10m, sliding: 1m` and `session: 30s` in a window,
  `.aggregate(n: count())`, and `join(A, B)` with its `.on()` and its window.
- Nor `.select({ ... })`, `.tap(|e| => ...)`, `.merge(a, b)`, `match`, a
  function whose body is in braces (they do not parse), `.alert(webhook:
  ...)` (E104), `.enrich(...)` (E103), `context` (E101), `now()`, `map()`,
  `filter()` and `reduce()` (E050), `variance()`, `collect()` and
  `distinct()` in an `.aggregate()` (E070), or `http(base_url: ...)`: the
  connector reads `url` (W080). It offers `.select(name: expression)`,
  `.alert(message: ...)`, `count_distinct()` and `ema()`, and a sequence
  whose second step carries its `where`. Each completion is checked, as
  inserted, against the editor's own diagnostics.
- The hover texts showed the same refused forms, and `.window(tumbling(5m))`,
  events declared in braces, `|x| => x` and `match`. Each example a hover
  shows is now a program the editor accepts, which a test checks.

### Fixed: names, chains and arguments read as written

- A stream reads a named pattern declared below it, as one declared above
  (it never fired).
- A chain of streams passes its event on whatever its length: the
  eleventh stream of a chain received nothing.
- `count(distinct(x + 1))` counts the values of the expression (it was
  0), `ema(x, 2.0)` is `ema(x, 2)` (it was `ema(x, 12)`) and
  `percentile(x, 1)` is the largest value (it was the median).
- `count(x)` counts the events in which `x` has a value, as SQL's
  `COUNT(x)` and as examples/functions.vpl documented: an event without
  `x`, or with `x` null, is not counted. It counted every event, as
  `count()` does. An expression is counted where it has a value:
  `count(x > 3)` counts the events that carry `x`.
- `first(x)` and `last(x)` in `.aggregate()` read the first or last event
  of the window, and gave null when that event had no `x` or a null one.
  Now they skip such events, as `count(x)` does, and give null only when
  no event has a value.
- `.window(5 * 2)` is a count window of ten events, as `.window(2s + 3s)`
  is a five-second window. It was refused as a duration with no unit.
- A stream checks in time that grows with the number of streams. The
  search for a circle walked every path from every stream: a ladder of
  eighteen diamonds took a minute to load, in `check` and in the engine.
- An aggregate short of its arguments, or given a named one, gets one
  message: `ema(x)` gave E072 and E080, `sum(field: x)` two E080.
- `.emit as Alert(...)` emits `Alert` events, which the streams that read
  `Alert` get. The type was checked, then the stream's name was used. The
  engine API and the playground name such an emit by the stream it came
  from, with that stream's `.to()`.

### Added: a warning for a stream whose results go nowhere

- A stream with no `.emit()`, no `.to()` (nor `.print()`, `.log()`,
  `.tap()`, `.alert()`, `.process()`) that no other stream reads outputs
  nothing, at the end of the input too. `varpulis check` and the load warn (W004):
  `Program::warnings()` gives the load's warnings, `varpulis simulate`
  prints them before it runs, the WASM build's `load()` returns them in
  `warnings`, and `check` gives a refused program's warnings with its
  errors. A stream that brings a
  connector's events in (`Order.from(Bus, ...)`) is not warned about: the
  streams that read `Order` get them. The documentation's examples that
  ended at `.aggregate()` end with `.emit()`.

### Fixed — an event with no usable time moved the clock, late drops went uncounted

- An event whose time fields gave no usable time was placed at its arrival
  time. In a replay that moved the engine's clock to the present: a
  `.within()` saw hours go by, a time window closed, and the historical
  events after it were late. The engine now places such an event at the
  latest time it has read of the event's type, else at the latest time it
  has read of any type, else at its arrival time. It feeds none of these
  times, and starts or moves no type's clock, no watermark and no
  sequence's watermark. Only the types the program reads feed them, timer
  fires do not, and a snapshot keeps them. Under `TimerClock::EventTime`
  (`varpulis simulate`, `varpulis check`) it does not move the timers'
  clock either.
- The time it is given is a guess, and the runs and windows it joins judge
  it on that time. A time window or a join that takes the event moves its
  own clock there. At its arrival (no time read yet) or at another type's
  time (none of its own type read yet), that time can be ahead of the
  window's: a tumbling window then gives one result at the end, a sliding
  window stops giving results, a session window puts it into the next
  session, the columnar window drops the older events after it as late,
  and a join evicts the events it holds that the time puts outside its
  window.
- `timestamp` still has no value on it, and it still counts in
  `times_unreadable`. The emit it triggers still carries
  `@time_unreadable`. A match it opens and another event completes, a
  window result that counts it and an absence it starts carry no mark.
- A snapshot written by an earlier version has no placement times. The
  restore takes them from its source clocks. A source clock keeps
  only the events the watermark let through: for a type whose events all
  came too late before the snapshot, the next event with no usable time
  goes at the latest time of any type. The earlier version also moved a
  type's source clock to the arrival time of its event with no usable
  time: a snapshot it wrote after one holds that arrival, and the restore
  takes it as that type's latest time. A snapshot of v0.11.0 holds no
  source clocks: after it, until a type is read again, an event of that
  type with no usable time goes at the latest time read since the restore,
  else at its arrival.
- Events dropped for coming too late were counted nowhere. The new
  `late_events` loss counter counts them, once per event at each place
  that drops one: behind the watermark by more than a stream's
  `.allowed_lateness()` allows (before any stream reads it), and at a
  time window, after its window for the event has given its result (see
  the windows above). `Program::losses`, the playground and its `Losses`
  show it. The playground's example of late meter readings shows two,
  without its watermark.

### Added — a harness that looks for silent wrong results

- `crates/varpulis-engine/tests/silent_results/` runs seeded random programs
  and events two ways. *Differential*: the engine against a small reference
  evaluator written from `docs/` alone, for filters, sequences (`within`,
  `partition_by`, `.not()`), closures, `or` alternatives, absences, and
  tumbling and count windows with their aggregates. *Metamorphic*: the
  engine against itself, on runs the documentation says give the same
  result (batches against single events, a snapshot restored after every
  event, every timestamp moved, events of a type the program does not name,
  the same program written another way, one partition key, a filter in a
  stream of its own, a second program in the file). A case differs "in
  silence" when the output is not the documented one and no load error, run
  error or loss counter says so; the test prints its seed, its program and
  its events reduced to the ones that matter.
- 250 cases per test by default (`VARPULIS_SILENT_CASES`,
  `VARPULIS_SILENT_SEED`). The defects it found on the way are pinned as
  `#[ignore]`d tests, each with its reason, for their fixes to un-ignore;
  the default run stays away from them through `gen::Knobs`.

### Fixed — values missing from an emit, or computed from part of a list

- An `.aggregate()` field that was a literal (`pipeline_id:
  "device-stats"` in `examples/iot/device_stats.vpl`) or combined an
  aggregate with a number (`octets: (max(x) - min(x)) * 8`, `sum(x) + 1`)
  was left out of every result, with only a log line: the aggregator could
  not compute a literal. A literal now works there, as a constant. Changed
  behaviour: any other field the aggregator cannot compute (a function it
  does not know, `%`, a comparison, a bare field, a string in arithmetic)
  is a load error naming the field, where it was left out. The language
  tutorial's `customer: Customers.name` is now `last(Customers.name)`. An
  aggregate function registered from Rust (`register_aggregate_udf`) now
  works in `.aggregate()`, where its field was left out too.
- Changed behaviour: there is one clock. `timestamp` and `alias.timestamp`
  are the event's time, in epoch milliseconds: the time `.within()`,
  windows and timers use. On an event stamped any other way than by a
  `timestamp` field (`@timestamp`, `ts`, `@5s` in an event file) they had
  no value, and where a `timestamp` field differed from the event's time
  (epoch seconds next to `@timestamp`, an RFC 3339 string) they read the
  field. This holds in a `.where()`, a step's condition, an `.emit()`, an
  `.aggregate()` (`first(timestamp)`, `min(timestamp)`), a closure's
  `first(b).timestamp`, `last(b).timestamp`, `b[0].timestamp` and
  `max(b.timestamp)`, a type name read as an alias (`A.timestamp`), and a
  stream that reads a pattern's match events. A `timestamp` field that
  differs from the event's time is shadowed. The decoder now also takes an
  RFC 3339 `timestamp` string as the event's time, after `@timestamp` and
  `ts`. A sequence stream without `.emit()` passes on match events that
  carry `alias_timestamp` for each alias. A `.pattern()` matcher's events,
  `count(distinct(timestamp))` and `.increasing(timestamp)` read the
  event's time too.
- Changed behaviour: every decoder reads an event's time with one
  function, from `@timestamp`, `ts`, `timestamp`, `UtcTime` and
  `TimeCreated` in that order, in the documented forms only (RFC 3339 with
  `Z` or an offset, an integer in epoch milliseconds, and `UtcTime`
  without an offset as UTC). Event files, which feed `varpulis simulate`
  and the playground, read `ts` and `timestamp` again, and the JSON
  decoder reads `UtcTime` and `TimeCreated`. A time field in no accepted
  form (no offset, `yesterday`, a month 13, a number in a string, a
  float, nanoseconds) was silently replaced by the arrival time: the event
  is still placed there, but `timestamp` has no value on it, and the new
  `times_unreadable` loss counter counts it. An event that takes its time
  from it (an `.emit()`, a `.process()` emit, a stream that passes events
  on, a sequence it completes) has no usable time either. An event that
  leaves the engine with no usable time carries `@time_unreadable: true`,
  present only then. An input event that carries `@time_unreadable: true`
  has no usable time either, so engines that read each other's output
  keep the state; any other value of that field is ignored.
- A closure whose condition reads its own alias in an expression
  (`v > x.v * 1.1`, `v >= abs(x.v)`, `v == x.v + 0.0`) never matched: only
  a plain `v > x.v` counted as a reference to the alias, so the first
  event was judged with nothing bound to it. Such a condition now compares
  each event with the last one the closure took, and the first with the
  step before it, as `v > x.v` does; a closure no longer postpones its
  condition to the end. The enumeration of a postponed condition, now
  reached only through the Rust API, bound the first alias the condition
  names instead of the closure's. `values_in_emits.rs` checks that six
  conditions written both ways give the same matches. Changed behaviour:
  on the closure's first event, when the step before it has no field to
  compare with, a read of the alias is unknown, and `and`, `or`, `not`
  and `if` combine in three-valued logic: the event is taken unless the condition
  is false whatever the alias holds. The whole condition was skipped, so
  in `v > x.v and ok == 1` an event with `ok == 0` could open the closure,
  and a closure that starts the pattern checked only the event's type.
- Changed behaviour: `sum`, `avg`, `min`, `max` and `variance` of a list
  have no value when the list holds anything but numbers, or a NaN; they
  skipped those elements and computed from the rest. `avg`, `min`, `max`
  and `variance` of an empty list have no value either (`avg([])` and
  `variance([])` were `0.0`); `sum([])` is `0.0`. `sort` orders numbers
  by value, an integer against a float as `<` does, and has no value for a
  list that mixes kinds or holds a NaN, which it left as it was. `map` has no value when
  the result for an element has none, or, with `(a, b) =>`, when an
  element is not a pair of two, and `filter` when its condition has no
  value for an element: they left those elements out. A `.where()` that
  reads such a value drops the event and counts it in
  `filters_without_value`.
- The validator flags a `.pattern()` body that is not a lambda
  (**E014**), which the engine refuses at load, so the editor shows it.

### Fixed — a sequence step decides as a `.where()` does

- A step that names a stream which only filters (`stream Picked =
  A.where(v in ["x", "y"])`, then `Picked as a -> B ...`) dropped the
  stream's `.where()` whenever it held an operator the step compiler did
  not translate (`in [...]`, `not in`, arithmetic, a call): the step took
  every event of the source type, and the pattern alerted on events the
  stream itself rejects. The same loss struck a step's own `where`
  (`k == a.k and v in a.allowed` kept no condition at all) and a
  `-> NOT C where ...` step. Every condition now converts; what the
  pattern engine cannot compare itself is left to the expression
  evaluator.
- `.not(S where ...)` naming a stream which only filters waited for an
  event of type `S`, which never comes: it cancelled nothing. It now reads
  the stream's source type and `.where()`, as a step does.
- A user function in a step's condition, or in the `.where()` of a stream
  a step names, had no value: the step never matched and nothing counted
  it. Steps now call the program's functions, cut past `MAX_CALL_DEPTH`
  and counted in `calls_cut` as in a `.where()`.
- A step's condition without a value (a missing field, a type mismatch)
  now counts in `filters_without_value`, once per event however many runs
  it was offered to, also when the predicate index skips the runs of an
  event that lacks the field they are filed by. A step that names a
  filtering stream leaves the count of that stream's `.where()` to the
  stream, which judges the same events.
- `calls_cut` counts an event once per operator, as
  `filters_without_value` does: a step counted it once per run it was
  offered to, an `.emit()` or a `.select()` once per field cut.
- The condition of a step and of a `.where()` read alike where they
  differed: two timestamps or two durations compare in a step as in a
  `.where()`, `not` of a non-boolean has no value in both, and
  `m.country` on a step reads the event's map `m` unless `m` names a
  step, with or without the predicate index.
- Changed behaviour: in a `.where()`, two strings now compare in code
  point order, as they did in a step (`s < "b"` had no value there and
  dropped every event).
- Changed behaviour: a `.pattern(p: events => ...)` matcher is now read
  as a `.where()` condition on the events, with `events` and the lambda's
  parameter bound to them. Its own evaluator let every event through when
  the matcher had no value (a name it does not bind, a type mismatch);
  only `true` lets them through now, and a matcher without a value drops
  them and counts them in `filters_without_value`. That evaluator also
  lacked `not`, indexing (`events[0].n`), `if`, `null`, list literals and
  user functions, and an `and` or `or` with one operand without a value
  had none as a whole. A body that is not a lambda (`.pattern(p: A -> B)`,
  `A and B`, `A or B`, `not C`), which nothing evaluated, is refused at
  load. `flatten`, `sliding_pairs`, `variance`, `count` of an array and
  `min`/`max` of one array, which only that evaluator knew, are built-ins
  everywhere.
- `crates/varpulis-engine/tests/where_as_a_step.rs` checks it: for 80
  conditions over a corpus of events (missing fields, nulls, type
  mismatches, `in`, `not`, nested `and`/`or`, user functions, calls cut,
  comparisons between fields), a `.where()`, a step that names the
  filtering stream with and without the predicate index, and a step's own
  `where` pass the same events and count the same losses.

### Added — the playground runs in the browser

- `site/playground/` is a static page that runs the engine compiled to
  WebAssembly: pick one of the `examples/playground` examples, edit its
  program or its events, press Run. Nothing is sent to a server; the old
  playground's API went with the platform (ADR-008). The results table
  shows every emit, the loss counters are shown on every run (zeros
  included, non-zero highlighted), errors point at their line and column,
  and a share link carries the program and events in the URL fragment.
  `make playground` builds it, `make playground-test` runs every example,
  its controls and its share link in a headless Chromium, and the
  `Playground` workflow does the same on pull requests.
- `varpulis-engine-wasm` exports `simulate(vpl, events)`: the run
  `varpulis simulate` makes (check, compile on event time, feed the `.evt`
  text, end of input), returning the emits, the losses and positioned
  diagnostics as JSON.

### Fixed — `.watermark()` in WebAssembly

- A stream with `.watermark()` trapped in a WebAssembly build: the
  per-source watermark tracker stamped each event with the wall clock
  (`Instant::now()`, which `wasm32-unknown-unknown` does not have) into a
  field nothing read. The field is gone.
- A `.evt` line whose `@` time does not parse is reported with its line
  number, like every other error in the file.

### Fixed — deep recursion no longer aborts the process

- A user function that recursed deeply overflowed the stack, which aborts
  the process: `f(1000)` on `fn f(n) = if n <= 0 then 0 else 1 + f(n - 1)`,
  `return f(n)` on any event, a chain of 2000 functions each calling the
  one before. Calls now nest at most 256 deep (`MAX_CALL_DEPTH`), the same
  in debug and release builds: they run on a stack grown on demand, so the
  limit is not the stack's size. Recursion stays allowed. In WebAssembly
  (the browser playground, any wasm embedder) the limit is 64: the frames
  also run on the JavaScript engine's stack, which wasm code cannot grow,
  and 256 levels of a body with its call 20 operators deep ran out of it.
- A call past the limit is cut, and the cut fails the whole evaluation
  that made it: no `coalesce`, `is_null` or `??` turns it into a value,
  and no `:=` keeps an old value in its place. The `.where()` drops its
  event, the `.emit()` emits nothing, a `.process()` call emits none of
  what it had emitted and an `.enrich(..., key: ...)` looks nothing up. Each cut evaluation counts in
  a new loss counter, `LossCounters::calls_cut`, which `Program::losses`
  reports with the others and the playground shows.

### Fixed — a constant too deep to substitute is refused where it is declared

- `const k0 = 1`, `const k1 = [k0]`, ... nests one level per line once the
  constants are substituted: 4000 of them crashed `Program::check`, and
  `{a: k}` of a deep one crashed `feed_json`. A constant deeper than 256
  levels is now refused at its declaration, and an expression that a
  constant would make deeper than 256 at its statement. The constants may
  hold at most a million nodes together, so constants that double at each
  line (`const k1 = [k0, k0]`) are refused at the declaration instead of
  filling memory. A constant's uses in streams are not counted: a list of
  10 000 indicators read by 100 streams is fine.
  Since a deep chain stops at 256, gathering constants is no longer
  quadratic in their number.

### Fixed — a keyword is a whole word

- The grammar matched its keywords with no word boundary: `ifc then 1 else 2`
  parsed as `if c then 1 else 2`, `1or 1` as `1 or 1`, `a inner` as
  `a in ner`, `letter = 1` as `let ter = 1`, a pattern step `-> allocation`
  as `-> all ocation`. A name that starts with a keyword (`ifName`,
  `order_id`, `isUp`, `trueValue`) is now always a name, and a keyword must
  end where its word ends. Besides the misreadings, the false starts made a
  filter like `.where(ifName == "eth0" or ifName == "eth1" or ...)` backtrack
  exponentially: 20 alternatives took 4.4 s, 25 ran into the 10 s parse
  timeout. 30 now parse in well under 100 ms.
- Behaviour change: a keyword or a number glued to the word after it is a
  parse error now, where it used to be read as two tokens (`1or 1`,
  `ifc then`, `5mins`, which read as `5m in s`). Next to punctuation a keyword still needs no space:
  `(1)or(2)`, `if(c)then(1)else(2)`. No program under `examples/` or in the
  docs relied on the old reading.
- The depth pre-scan counts a keyword only as a whole word, so long filters
  on fields like `ifName` or `order_id` are no longer refused as too deep.
  It also charges one comparison per segment rather than one per
  alternative, since a comparison holds no other: `a == "x" or a == "y" or
  ...` counted two levels per alternative and was refused from about 150;
  it now fits up to about 250 alternatives, the depth of the tree it
  builds.
- A parse that runs away now stops: pest's call limit is set to a billion
  rule calls (real programs make about ten per byte). The parse timeout
  returned to the caller but left the parser thread running.

### Fixed — a `NOT` in the middle of a pattern matches

- `A -> NOT B -> C` compiled, loaded, and never matched. Every negated step
  was run as a trailing one: the run moved past it only when the pattern's
  `within` had passed without a B, and that same deadline ended the run, so
  C could never be taken. A negated step with a step after it now forbids
  B from the step before it until the run takes the step after it: a
  matching B in between invalidates the run, and C completes it at once,
  without waiting for the `within`. The `within` still bounds the run.
  The event that takes C closes the gap even when it fits the forbidden
  filter, so `A -> NOT B -> B where id == "k1"` is "the next B for k1, with
  no other B in between".
  Two in a row (`A -> NOT B -> NOT D -> C`) forbid both; after a closure
  (`A -> all X -> NOT B -> C`) the absence is watched from the closure's
  first event; before an `or` or an `and`, it ends with the first event of
  the alternative or operand the run takes. Events are judged in the order
  they arrive, as for the other steps. A snapshot taken while a run waits
  keeps the absence.
- E038: a pattern that starts with `NOT B` (nothing to judge the absence
  from) and `all NOT B` are refused at load. Both used to load and run as
  something else.

### Added — `timer()` runs in `Program`, on a clock the host names

- `Program` used to refuse every `timer()` source (E102): it has no thread
  to fire one. A host now names the clock at load:
  `Program::compile_with(vpl, &CompileOptions::new().timer_clock(clock))`
  (and `Program::check_with` for the same verdict). With `TimerClock::Host`,
  `Program::next_deadline()` is when a timer is next due and
  `Program::fire_due(now)` fires what is due at `now` and returns what that
  emits, downstream patterns included. The first call starts the
  schedules: `timer(p, initial_delay: d)` fires first at `now + d + p`, then
  every `p`. With `TimerClock::EventTime`, every event fed also moves the
  timers' clock to its time when later, and a timer due at or before an
  event's time fires before that event, so a replay, or one batch against
  the same events fed one by one, fires the same timers in the same places.
  `varpulis check`, `varpulis simulate` and the browser build use
  `EventTime`.
- `Program::compile` without a clock still refuses a `timer()` with E102,
  whose hint says how to name one: a timer nothing calls `fire_due` for
  would compile and never fire. The editor shows the verdict of a host that
  drives its timers (`check_sync_engine_support`).
- A clock that jumps over several deadlines of a timer fires it once,
  stamped with the latest deadline reached, and counts the others in the new
  `LossCounters::timer_periods_skipped`. The next deadline stays on the
  schedule the first call fixed, however late the host calls, across jumps
  of centuries too. A clock that goes back fires nothing. `fire_due` refuses
  a time outside the years 1677 to 2262 with `Error::Time`; under event time
  such an event does not move the clock. The fired event is
  `Timer_<stream>`, timed at its deadline, with that deadline as a
  `timestamp` field in epoch milliseconds. It is the engine's own: a
  declared `.watermark()` never drops it as late, and it does not count as
  a source of the watermark.
- A snapshot keeps the timers' clock and each one's next deadline
  (`EngineCheckpoint::timers`, absent from older snapshots, which restore
  with the timers not started). `timer_periods_skipped` counts since the
  `Program` was built, across restores, like the other losses.
- Still refused with E102 whatever the clock: a period or `initial_delay`
  that is not a duration literal (it used to become one second, or be
  dropped, with a log line) and a period of zero.
- `LossCounters`, `EngineSupport` and `CompileOptions` are
  `#[non_exhaustive]`: build a `LossCounters` from `Default`, an
  `EngineSupport` from its constants, `CompileOptions` from `new()`.

### Added — `and` and `or` between the steps of a pattern

- `A and B` matches both events, in either order, within the pattern's
  `within`; `A or B` matches either. Between steps `and` binds tightest,
  then `or`, then `->`, and parentheses group:
  `X -> A or B and C -> Y` is `X -> (A or (B and C)) -> Y`. They are written
  in `pattern` declarations. See the SASE+ patterns guide.
- The operands of an `and` are single events, or `or`s of single events:
  `(A or B) and C` waits for C and either of A and B, in one state. A
  `where` that reads a sibling's alias (`A as a and B where id == a.id as b`) is judged once that
  sibling has matched; an event that comes first waits for it, at most 20 per
  run. Under event time the window counts from the earliest event, whichever
  came first. A checkpoint keeps the operands a run has matched and the
  events that wait. Under the default `.stam()` each run pairs with its
  first partner: A, B1, B2 gives one match, (A, B1), as `A -> B` does.
- The alternatives of an `or` can be sequences or `and`s, and a run follows
  all of them at once: an event that starts an alternative needing more
  events forks the run, and the first copy to complete its alternative ends
  the others, so a run gives at most one match through an `or`; when one
  event completes several, the leftmost alternative wins. Under `.strict()`
  the event that forked is the run's next event, so a later one starts no
  other alternative. At the run cap a fork evicts only outside its own
  family; when it cannot, the run commits to that alternative, counted as a
  dropped run. A shared alias names whichever alternative matched.
- The validator refuses `NOT` or `all` inside `and`/`or` and a sequence inside
  `and` (E035), one alias on two operands of an `and` (E036) and operands that
  read each other's alias (E037). It warns on a later step that reads an
  alias only some alternatives bind (W037), and on a `where` that reads an event type's name
  as a value (W038), which is what `A where x > 1 and B` does: the filter
  takes the `and`.
- Fixed on the way: a pattern that one event completes (`pattern P = A`,
  `A or B`) emitted its match only when the next event arrived; it now emits
  at once. An AND inside a sequence moved its run into the AND on any event,
  even one it did not take. A run restored from a checkpoint inside an AND
  lost the operands it had matched. A closure followed by an `and`
  (`A -> all B -> (C and D)`) moved its run into the `and` on any event that
  was not a B, which then sat on its stack. A closure followed by `NOT C`
  never completed: the absence is now watched from the closure's first
  event. A named pattern the engine cannot compile is now a load error; it
  used to be dropped with a log line. Constants are substituted inside `and`
  and `or`.
- Changed behaviour: a closure followed by another closure
  (`A -> all B -> all C`) used to emit nothing; it now emits its match.

### Changed — an event looks up the runs it can advance instead of visiting them all

- Without `partition_by`, every event visited every run waiting in a
  sequence: with `A as a -> B where key == a.key` and 10 000 runs waiting,
  an event cost 1.3 to 2.7 ms, and each new run visited all the others, so
  10 000 runs took 2 s to open. The engine now files a waiting run under the
  captured values its next step compares against (a hash bucket for `==`, an
  ordered set for one bound, an interval tree for two) and an event takes
  out only the runs its values can reach. Each one still goes through its
  whole predicate: the index narrows the visit, it never decides a match.
  From 8 waiting runs on, an event costs 0.24 to 0.34 µs when it advances
  none and 1.2 to 4.4 µs per completed run and its reopening, up to 100 000
  runs; 100 000 runs open in 0.07 to 0.14 s. A run costs about 80 to 100
  more bytes.
- The comparison may be written either way round (`a.key == key`), and the
  captured side may be scaled or shifted by a number (`price > a.p * 1.05`):
  the index computes that bound exactly as the expression evaluator does.
- Under 8 waiting runs, visiting them all is cheaper and the engine does
  that; it goes back to it under 4. `SaseEngine::with_predicate_index(bool)`
  forces either way, and `VARPULIS_SASE_INDEX=1` or `0` sets the default.
  The index stays off under strict contiguity and with global negations,
  and a run that has a pending negation, an AND or a Kleene capture stays in
  the visited list. With `partition_by`, see the next section.
- The matches one event completes are now emitted in the order their runs
  were created, with or without the index. Before, they came out in the
  order of the run list, which removals reshuffled. A checkpoint lists runs
  in creation order and a restore keeps it (`Run::seq`).
- `ExprEvaluator::indexable_comparisons` (default `false`) tells the index
  whether it may plan comparisons written as expressions; the runtime's
  evaluator says `true`.
- The index gives back the room of a burst of keys as their runs end. It
  kept it, and an event that lacks a field the runs are filed by walks
  that room to find one run to judge it.

### Changed — with `partition_by`, an event looks up the runs of its partition it can advance

- An event visits only its partition's runs, but it visited all of them: a
  partition with many runs waiting (a key of low cardinality, or many orders
  waiting under the same key) cost one predicate evaluation per run, per
  event. With `A as a -> B where ref == a.ref`, one event completing a run
  and one reopening it cost 179 µs with 1 000 runs in one partition and
  44 µs with 4 partitions of 250; they now cost about 2 µs. Each partition
  that holds 8 runs files them in its own index, as the non-partitioned runs
  are, and lets them go under 4; `VARPULIS_SASE_INDEX` and
  `with_predicate_index` apply to partitions too. A partition of a run or
  two never builds one, and costs what it cost before (within 2 % of
  instructions, no measurable time). With 100 000 partitions of 9 runs, the
  indexes take less memory than the visited lists they replace.
- **Emission order within a partition.** The matches one event completes in
  a partition now come out in the order their runs were created, as the
  non-partitioned ones already did, and so do the matches a deadline
  confirms (a negated step). Before, they came out in the order of the
  partition's run list, which removals reshuffled: `A(k0), A(k1), A(k1),
  B(k0), B(k1)` on `A as a -> B where key == a.key`, in one partition, gave
  `[a=3, a=2]` for the last event and now gives `[a=2, a=3]`. When one
  event completes several runs, a downstream `.limit()`, `.distinct()` or
  count window can therefore keep different matches than before.
- The copies a run forks at an `or` are now numbered in the order of the
  runs they were forked from, with or without `partition_by`. Before, they
  were numbered in the order the pass visited their parents, which the
  index changes: with an `or` whose alternatives start with the same event,
  the index could change the order of the matches and, at the run cap,
  which parent's copy was kept.
- `SaseEngine::partitioned_runs` now maps each key to a `Partition`: the
  visited `runs`, and the runs parked in the partition's index
  (`Partition::parked_runs`, `all_runs`, `len`). `parked_run_count` counts
  the runs parked in every index.

### Changed — an absence over many open keys no longer costs them all per event

- In event time, the sequence engine swept every partition's runs on each
  event it received, to confirm absences and drop the runs past their
  deadline. An absence partitioned by a key with many open at once ("orders
  not acknowledged within 4h", one order a second, about 14 000 open) paid for
  all of them on every event: 95 000 events took 38 s. The engine now keeps
  the partitioned runs' deadlines in order and visits only the partitions
  with one due: the same 95 000 events take 0.45 s, with the same alerts, and
  950 000 events with about 144 000 open take under 8 s (`main` did not
  finish them in ten minutes). A partition whose runs are all gone leaves
  the map when its own events empty it, and the index drops the entries of
  runs that completed early each time it doubles, so a long `within` does
  not keep a day of them.
- `SaseEngine::resume_after_restore` rebuilds, after a restore, what a
  checkpoint does not keep: the negated steps' constraints and the order of
  the deadlines.

### Changed: the deadlines of a pattern with no `partition_by`, and the end of the input

- A pattern with no `partition_by` keeps the deadlines of its open runs in
  order, as one with `partition_by` does: with thousands of absences open,
  the next one due is at hand, and time reads the runs only once it has
  passed one.
- At the end of a bounded input, what a stream makes of a result keeps a
  link to the way that result came by. The memory grows with the number of
  results, however long the chain of streams they go down: 250,000 results
  through 200 streams below a window take 200 MiB.

### Fixed — a cancellation that did not cancel

- `.not(C)` on a stream that reads a named pattern (`stream X = AThenB.not(C)`)
  was parsed, and `C` was routed to the stream, but the pattern was never
  given the cancellation: A, C, B raised the alert as if `.not(C)` were not
  there. It now cancels the pattern's runs as it does an inline sequence's,
  per partition when the pattern has one.

### Fixed — rules that ran and never fired

- An absence (`-> NOT B within X`) completed only when an event reached the
  pattern: its deadline was checked against the pattern's own watermark,
  which nothing else moved. On a live stream that went quiet after the
  trigger ("no acknowledgement within 4h", "no heartbeat within 5 minutes")
  the alert never came, and a pattern that read a derived stream never saw
  the events that stream filtered out. An absence now completes on the clock
  of the type that can cancel it: after any batch that takes that clock past
  its deadline, and with an idle grace on a quiet source too. The end of the
  input completes those whose deadline the latest time read of the
  pattern's types has passed. The completed match is dated at its deadline.
- A restored program lost every absence it was waiting out: a snapshot keeps
  the run and the state it is in, not the constraint that entering the
  negated step attached to it, and the run came back without one. The
  forbidden event no longer cancelled it and, at its deadline, it was dropped
  instead of completing. The constraint is rebuilt from the step on restore
  (`SaseEngine::resume_after_restore`).
- A window fed by a source that went quiet never closed: only an event of
  that source moves its event time, so a brute force on a sparse source (VPN
  logons, one application's log) was raised whenever the source spoke again.
  A live host now sets an idle grace (`Program::set_idle_grace`): once a
  source has sent nothing for the grace, its event time moves on with the
  wall clock, less the grace, both at the end of each batch and on
  `Program::tick()`, which the host calls while nothing arrives. Each
  source's clock is kept in the snapshot (`EngineCheckpoint::source_clocks`),
  so the windows a restarted host restores close on time too. Without a
  grace, the default, a program is judged in event time alone, as a replay
  needs.
- A sequence step that names a derived stream (`Burst as b -> ...`) was
  compiled onto that stream's source type, with the stream's first
  `.where()` as the step's predicate. For a stream that only filters that is
  the same thing; for any other it was not. Over an aggregate the step
  matched the raw events instead of the results, so `Burst as b -> Logout`
  never fired when the aggregate had a `.where()` and `b.n` was null when it
  had none; a stream with two `.where()` lost the second; and a stream with
  an `.emit()` gave the step its input instead of what it emits, unlike any
  other stream below it. Only a stream that does nothing but filter, once,
  is still read at its source; any other is read by what it outputs. A first
  step's own filter (`Uploads where host == "a" as u`) now applies on top of
  the stream's filter instead of replacing it, as it already did for later
  steps.
- A time window closed only when a later event reached that same window. A
  window over a filtered stream waited for the next event that passed the
  filter, a partitioned window for the next event of the same partition: a
  brute force counted per address, followed by a successful logon, never
  raised its count on a live stream (`simulate` hid it by closing every
  window at the end of the file). The engine now keeps a clock per input
  event type and, after each batch, closes every window the clocks of the
  types feeding it have passed, whatever stream or partition moved them;
  windows close upstream first, so what one emits reaches the windows below
  before they close (window results closed by a watermark or at the end of
  the input used to reach the output only, never the streams below). With
  `.watermark()` the window closed on the slowest event type of the whole
  program, so one type that went quiet held back every other window; a
  window now waits only for the types that feed it, and `out_of_order` holds
  it that much longer. Partitioned windows keep their deadlines in order, so
  the clock visits only the windows it closes.
- `.stnm()` changed nothing. ADR-006 and the patterns guide promise that
  under skip-till-next-match an event takes part in at most one match, and
  every event that could open the pattern opened a run under every strategy.
  An event that extends a run now opens no other one under `.stnm()`, so
  `.stnm().longest()` makes one alert of a brute force of any length; the
  shipped rule uses it (one alert where it made one per failure).
- A top-level `let` or `const` is what a stream reads under that name.
  `.where(x > threshold)` read a field `threshold` from the event (stream
  expressions had no program values in scope, and `const` was not loaded at
  all), so a rule with a named threshold compared against nothing, or against
  whatever an event carried under that name. Constants that fold to a literal
  are now substituted at parse time, wherever the program declares them;
  aliases, lambda parameters and a block's own `let` shadow them. A `var`
  stays invisible to streams, as documented.
- A Kleene closure followed by another step (`A -> all B -> C`) matched
  before C. Under the default `.each()` the engine emitted a complete match at
  every B, as if the closure ended the pattern, then dropped the run when C
  arrived. The shipped brute-force rule raised 6 critical "brute force
  succeeded" alerts for 4 failed logins and no success, and none for the
  success; the card-testing example alerted on small purchases before any
  large one. `.each()` now emits once per closure event when C arrives, each
  match holding the closure as it stood at that event; a closure that ends the
  pattern still emits as it grows. The rule itself now uses `.longest()`, one
  alert per failure that could have opened the attack.
- A program that evaluated `arr.filter(x => ...)` or `arr.map(x => ...)`
  (both documented), `a?.b` or a timestamp literal
  aborted the whole process with a stack overflow: the evaluator's fallback
  for a kind of expression it did not list called the evaluator again with the
  same expression. An abort is not a panic, so a host running several units
  (Vejas) went down with all of them. A lambda whose body is a block
  (`x => { let y = x * 2 ... }`) now evaluates too. Every kind is now listed, with no
  fallback, so a new one is a compile error instead.
- A condition on a field the event does not carry is false in `.where()`, as
  it always was in a `->` sequence step. `a == "x" or ends_with(b, "y")` used
  to fire only on events that had a `b`, `selection and not filter` dropped
  every event without the filter's field, and the same predicate answered
  differently in the two places. `and` and `or` now stop at the first operand
  that decides.
- A field the event does not carry, passed to a function, is `null` in its
  own position. It was dropped from the argument list, so `is_null(b)` never
  held for a missing `b` and a user function received its later arguments
  shifted one place left.
- `varpulis simulate` reads a JSON line the way a live source does: `EventID`
  and `Channel` stay fields of the event (they were dropped, so a rule testing
  `EventID == 4625` fired on the bus and never in a simulation), and an
  explicit `"type"` wins over the type guessed from `EventID`.
- `varpulis check` runs the semantic validator again, as the documentation
  said it did. Since the CLI was rewritten on the engine crate it parsed and
  loaded only, so an unbounded closure (W003), a misspelled event type (E033)
  or a regular expression that cannot compile (E052) all checked "ok".
  `Program::check` is the same check for a host (Vejas's `vpl-check`), and
  `Program::check_with_warnings` returns the warnings. A program that declares
  no event type is open, as the engine is: E033 applies once one is declared.
- `coalesce`, `unique` and `clamp` were documented as implemented and were
  not; they are now. `now()` was documented and never existed; the table no
  longer lists it (a rule runs on the time its events carry).
- `varpulis check` reports a function it does not know wherever a stream
  evaluates one (**E050**): `.where()`, `.emit()`, `.having()`, a `->` step's
  filter. It only looked at `let` values, so `ends_wiht(Image, ...)` checked
  "ok" and never matched. Its list of built-ins is now the evaluator's, kept
  so by a test in both directions: it listed `to_lower`, `concat`, `now`,
  which the engine never evaluated, and did not know `lower`, `is_null`,
  `substring` or `regex_match`. Three shipped examples called `now()` and
  `str()`, which never existed; they now use the event's own timestamp and
  `to_string()`.
- The builtins table no longer lists `flatten` and `arr.min()`/`arr.max()`
  as implemented; outside `.pattern()` lambdas they answered nothing.

### Added

- Single-quoted strings are raw, as in Sigma's YAML: a backslash is only a
  backslash, even last (`'\AppData\Local\Temp\'`, which a double-quoted
  string cannot end with), and `''` is one quote. The type documentation had
  listed `'world'` as a string all along; the parser refused it.
- A field whose name is not an identifier is written between backticks,
  wherever an expression reads a field: `` `cs-uri-query` ``, `` p.`sc-status` ``.
  Web and proxy logs name their fields that way (W3C extended format), and a
  rule over them could not be written before.
- `regex_match(s, pattern)` / `s.regex_match(pattern)`, with Rust `regex`
  syntax: linear time, no look-around or back-references, each pattern that
  the program writes compiled once. `varpulis check` reports a literal pattern
  that does not compile as **E052** instead of loading a rule that never fires.

### Removed — the platform (ADR-008)

Varpulis is its engine. Retired in favour of [Vejas](https://github.com/cpoder/vejas),
where a VPL program is a `detect` unit with a durable consumer, snapshots and
replay: `varpulis-cli` (server, SaaS, auth, billing, deploy, coordinator,
federation), `varpulis-cluster`, `varpulis-mcp`, the thirteen connector
implementations, `varpulis-db`, `varpulis-datagen`, `varpulis-actors`, the
`varpulis` meta-crate, `deploy/`, the Docker-bound test suites, `demos/`,
`integrations/`, `starters/`, the stream builder and public site sources, the
SaaS and cluster scripts, the Homebrew formula, the container images, nine
broker-bound CI jobs and the platform's documentation. From
`varpulis-runtime`: its dependency on `varpulis-datagen`, sixteen features
that only enabled retired crates, the interactive session module, the Kafka
sink adapters.

### Added

- `varpulis-cli` is new and small: `varpulis check`, `parse`, `simulate -p
  program.vpl -e events.evt` on the engine crate. No `run`.
- `Program::snapshot` / `Program::restore` on `varpulis-engine` (#266): the
  engine's state as bytes the host keeps, with the deadlines of open
  sequences; a fresh program restored from them closes them.
- `varpulis-engine` (#264, #265): the engine as a library with no async
  runtime, decoding payloads with the connectors' own decoder, now in
  `varpulis-core`.


### Added

- **`varpulis-engine`: the CEP engine as an embeddable library with no async
  runtime.** Compile a VPL program, feed it events, get its emits with the
  `.to()` binding each one was routed to, and publish them on your own bus.
  `varpulis-runtime` is taken with its default features off, so
  `cargo tree -p varpulis-engine` names no tokio, broker client or server
  stack — 76 packages instead of 947 — and a new fast-gate job, *Engine Stays
  Runtime-Free* (`scripts/check-engine-deps.py`), fails the build if one ever
  appears. Time is event time: a payload's `timestamp` is the event's time, so
  a replay reproduces the same emits. This is the seam Vejas ADR-0031 embeds.
- `Engine::sink_bindings()` and `Engine::take_collected_outputs()` on every
  build of `varpulis-runtime`: the `.to()` declarations of a loaded program,
  and the outputs an end-of-input flush leaves behind, which an embedding host
  could not reach before.

### Changed

- **The coordinator now refuses to start on a control-plane bucket with fewer
  than three replicas.** It was a warning on stderr. The bucket is the only
  copy of the cluster's control state — the worker registry, the pipeline
  placements, the leader lease — so a single broker is a point of failure the
  Raft group it replaced was not, and a warning about that is a note filed
  where nobody reads it.

  The count is read back *from the broker*, not taken from
  `VARPULIS_CONTROL_PLANE_REPLICAS`: binding to a pre-existing bucket keeps
  its own configuration and ignores what you asked for, so a coordinator could
  request three and run on one with nothing saying so. A bucket status that
  cannot be read is treated as undurable rather than waved through.

  **Operators must act.** Point `VARPULIS_CONTROL_PLANE_URL` at a NATS cluster
  of at least three nodes and set `VARPULIS_CONTROL_PLANE_REPLICAS=3`; the URL
  now accepts the whole cluster comma-separated, so a coordinator can start
  while one node is down. An existing under-replicated bucket needs `nats kv
  edit --replicas=3`. For a laptop or a CI job,
  `VARPULIS_CONTROL_PLANE_ALLOW_SINGLE_REPLICA=1` permits one replica and says
  so on every startup.

  `deploy/demo/docker-compose.yml` now runs a three-node JetStream cluster
  instead of one broker.

### Removed

- **Raft.** Coordinator consensus is the JetStream KV control plane:
  leadership is a lease on one key, and every replicated write is a
  compare-and-swap against that store. The `raft` and `persistent` Cargo
  features, the `varpulis-cluster::raft` module, the `--raft*` CLI flags and
  the openraft dependency are gone — about 4,600 lines, and with them the
  yanked `validit` that `cargo audit` reported on every run.

  **Operators must act.** A coordinator started with `--raft` now refuses to
  start with an error naming what to set instead; it does not silently fall
  back to standalone. Set `VARPULIS_CONTROL_PLANE_URL` to a NATS cluster and
  `VARPULIS_CONTROL_PLANE_REPLICAS=3`, and give each coordinator a stable
  distinct `--coordinator-id` (defaults to `$HOSTNAME:$port`) and a reachable
  `VARPULIS_COORDINATOR_ADVERTISE_ADDR`. See `docs/operations/runbook.md` §1.3.

  Three Prometheus gauges go with it — `varpulis_cluster_raft_role`, `_term`,
  `_commit_index` — replaced by `varpulis_cluster_is_leader` and
  `varpulis_cluster_leadership_changes_total`. Alert rules built on the old
  names must be rewritten; `deploy/prometheus/alerts.yml` and
  `docs/operations/alerting.md` carry the replacements. `GET
  /api/v1/cluster/raft` is deprecated, now requires the Viewer role, and
  returns the new `/api/v1/cluster/consensus` shape rather than zeros under
  field names that described a log which no longer exists.

  The failure bound changes character rather than magnitude: a coordinator
  killed outright cannot resign, so its lease ages out on
  `VARPULIS_CONTROL_PLANE_TTL_SECS` (default 30s) before a standby acquires —
  where Raft used an election timeout. A clean shutdown resigns and hands over
  at once. And the single point of failure moves: the KV bucket is now the
  only copy of the control state, which on a single broker is a weakness a
  three-node Raft group did not have.

### Fixed

- **The NATS heartbeat path never replicated on a JetStream deployment.**
  `replicate_heartbeat` was un-gated from `raft` when every replicated write
  moved behind `Coordinator::replicate`, but its call site in
  `nats_coordinator::handle_heartbeat_message` was not. A worker homed on a
  non-leader coordinator therefore had its liveness invisible to every other
  coordinator, which could then false-mark it `Unhealthy` — audit finding C5,
  still open on that path. It went unnoticed because the only test asserting
  it was itself gated on `raft`, and no job built that test with the feature.

### Changed

- **`RunCheckpoint` is now `#[non_exhaustive]`.** It gains two fields
  (`deadline_ms`, `started_at_ms`) so a restored partial match keeps its
  `.within()` bound instead of becoming immortal. Both are `#[serde(default)]`,
  so checkpoints written by earlier versions still load. Adding public fields to
  a struct that external code could construct exhaustively is a breaking change,
  which the semver job correctly reports; sealing the struct takes that break
  once, on a 0.x release, rather than on every future field. Nothing outside
  `varpulis-runtime` constructs it.

### Fixed

- **`.within()` is now enforced against event time, not wall-clock arrival
  time.** The SASE engine defaulted to processing-time semantics and the VPL
  compiler never selected the event-time branch, so a run's WITHIN deadline was
  `now() + timeout` and expiry was decided by `now()`. Replaying a log therefore
  satisfied every temporal bound trivially — the whole file arrives inside a
  millisecond — so `.within(1h)` matched a two-hour gap, and a slow live reader
  could expire a window that no event had actually outrun. Every shipped
  detection rule was affected. Set `VARPULIS_SASE_TIME=processing` to restore
  the old wall-clock behaviour.
- **A WITHIN bound is no longer widened by `.watermark(out_of_order: D)`.** Run
  expiry is watermark-driven (and the watermark deliberately lags by `D`), but
  whether a given event may *complete* a run is now decided by that event's own
  timestamp against the run's deadline. Previously the lag turned into extra
  WITHIN budget.
- **A WITHIN bound on a pattern that starts through an AND branch or an epsilon
  transition is no longer dropped.** Only one of the four run-creation paths in
  `try_start_run_shared` applied the state's timeout; all four now do.
- **A restored checkpoint keeps its processing-time WITHIN deadline.** Restore
  hard-coded `deadline: None` and reset `started_at` to `now()`, so a restart
  erased the bound and made every restored partial match immortal. Both are
  wall-clock instants and are now persisted and restored verbatim
  (`RunCheckpoint.deadline_ms` / `.started_at_ms`; older checkpoints without
  the fields restore as before).
- **`BATCH 0` in an event file now stamps its events at offset zero** instead of
  reading as "no timing given". A JSONL line under `BATCH 0` kept its
  `Utc::now()` timestamp while later batches were stamped from the epoch, which
  put a file's first event decades after its last.

## [0.11.0] - 2026-07-17

Outcome of a full 11-scope codebase audit plus the distributed exactly-once
("Flink-parity") work. This release closes every audit critical and the
high/medium-severity findings — silent event drops, unbounded-memory growth,
cleartext credentials, and cluster control-plane gaps — and adds end-to-end
exactly-once checkpointing. (Documents everything since v0.10.0, which shipped
without a changelog entry.) No VPL language changes; a few connector/sink
behaviours changed — see **Changed**.

### Added

- **Distributed exactly-once checkpointing** — a two-phase-commit checkpoint
  barrier in the engine, a coordinator orchestrator, worker-side barrier handler,
  Raft integration, and a NATS checkpoint protocol, with checkpoint-based pipeline
  migration and recovery-commit of restored 2PC state.
- **Postgres CDC over TLS** — the CDC connector now honours `sslmode`
  (`require`/`verify-ca`/`verify-full`) via rustls, with CA pinning
  (`ssl_ca_location`) and optional mTLS (`ssl_certificate_location` /
  `ssl_key_location`).
- **Dynamic topic routing on Redis** — `.to(expr)` publishes to the evaluated
  channel (pub/sub) or stream key (streams), matching Kafka/MQTT/NATS.
- **Source auto-reconnect** — MQTT, Redis pub/sub, and Pulsar sources reconnect
  and re-subscribe after the broker drops the connection instead of going
  silently deaf.
- **Kafka dead-letter for undecodable records** — malformed source records are
  counted, logged, and (when a DLQ is configured) dead-lettered instead of being
  silently skipped.

### Changed

- **Dynamic `.to(topic)` on a sink that cannot route by topic now returns an
  explicit error** instead of silently delivering to the connector's fixed
  destination — the caller's routing intent is no longer dropped without a
  signal. Sinks that can route by topic (Kafka/MQTT/NATS/Redis/syslog/slack) are
  unaffected.
- **SequenceMatch build is now lazy** — per-alias `_events`/aggregate structures
  are materialised only when a downstream operator references them.
- Toolchain moved to Rust 1.95; `wasm32-unknown-unknown` target added.

### Fixed

- **Exactly-once correctness** — checkpoint windowed-aggregate state (C1); drain
  in-flight events before the snapshot (C3); commit source offsets inside the sink
  transaction (C4); checkpoint-barrier failures are now fatal rather than
  logged-and-ignored.
- **Event-time watermarks** — observed on all four dispatch paths (C2a); time
  windows close on watermark advance, not on event arrival (C2b); empty partition
  windows are evicted on advance.
- **Cluster control plane** — dead workers are detected via a replicated heartbeat
  sequence (C5); deploy/teardown/inject/migrate and auto-failover migration are
  routed over NATS when configured (C6); `/api/v1/cluster/raft` now requires auth.
- **Bounded memory** — `TrendAggregate` accumulation is bounded to the WITHIN
  window; SASE evicts empty partitions during cleanup; idle partition windows are
  evicted; event-file reads are capped; `S3StateStore` no longer panics on
  `block_on` inside the runtime; orphaned `.tmp` files are swept on
  `FileStore::open`.
- **Connectors** — `HttpSink` returns `Err` on a non-2xx response instead of
  silently dropping events; hot reload preserves Sequence/Join routing.
- **Parser/evaluator safety** — checked integer arithmetic, saturating timestamp
  parsing, order-independent map `Hash`/`Eq`; run-grouped dispatch preserves
  cross-stream FIFO interleave.
- **Kafka hot path** — allocation-lean rewrite: 88.5k → 136k+ eps on the Arroyo
  filter benchmark.

### Security

- **CDC replication slot name** is validated to close a SQL-injection hole.
- **CDC replication is no longer cleartext** — `sslmode` is honoured (was silently
  ignored under a hardcoded `NoTls`).
- **Credentials are redacted from `Debug`** across Kafka, Redis, HTTP, Pulsar, the
  generic `ConnectorConfig`, and `ConnectorProfile` — passwords, tokens, and API
  keys no longer leak into logs, error chains, or panic messages.
- **Internal API-key checks are constant-time**; the standalone server caps
  concurrent WebSocket connections; the public pipeline-graph endpoints bound VPL
  parse cost so they cannot be used for CPU-exhaustion DoS.

## [0.9.0] - 2026-03-26

### Added

- **`varpulis interactive --json`** — Agent-friendly JSON-line protocol on
  stdin/stdout for driving streaming sessions programmatically. Commands:
  `load_vpl`, `inject`, `generate`, `subscribe`, `get_topology`, `set_trace`,
  and more. Responses stream as one JSON per line.
- **`varpulis interactive` (TUI mode)** — Split-pane terminal UI with ratatui:
  topology graph (top-left), scrolling event stream (top-right), VPL input
  (bottom-left), live metrics dashboard (bottom-right). Behind `tui` feature.
  Key bindings: Tab to switch panes, Ctrl+G toggle datagen, Ctrl+T toggle trace.
- **Interactive session core** (`varpulis-runtime::interactive`) — Protocol-first
  architecture with `InteractiveSession`, `SessionCommand`, `SessionResponse`.
  Supports engine hot-reload, embedded datagen, trace integration, subscription
  filtering, and pipeline topology.
- **MCP interactive tools** — 3 new Model Context Protocol tools:
  `start_interactive_session`, `send_interactive_command`, `get_interactive_events`.
  AI agents can create sessions, send commands, and retrieve streaming events.
  Sessions auto-expire after 10 minutes idle.

## [0.8.0] - 2026-03-26

### Added

- **`varpulis infer`** — Infer VPL `event` type declarations from .evt or JSONL
  sample data. Supports type promotion (int+float→float), flat and nested JSONL,
  configurable sample size.
- **`varpulis connector list/info/test`** — Discover and inspect available
  connectors with formatted tables, config parameters, and example VPL snippets.
- **`varpulis simulate --watch`** — File watcher re-runs simulation on .vpl/.evt
  changes with 300ms debounce. Parse errors shown without stopping the watcher.
- **`varpulis repl`** — Interactive VPL shell with `:load`, `:event`, `:events`,
  `:reset`, `:streams` commands. Maintains engine state between events. History
  persisted to `~/.varpulis_history`. Behind `repl` feature flag.
- **`varpulis simulate --trace`** — Pipeline explain mode showing per-event flow:
  stream matching, operator pass/block, pattern state, emitted events. Colored
  output with PASS (green) / BLOCK (red) indicators.
- **`.alert()` operator** — Side-effect operator for webhook notifications with
  `{field}` template interpolation. Fire-and-forget via `tokio::spawn`. Events
  continue downstream (not consumed). LSP completion and hover docs included.
- **Pipeline graph API** — `POST /api/v1/pipeline/graph` (VPL→JSON graph) and
  `POST /api/v1/pipeline/generate` (graph→VPL) for visual pipeline builders.
  Both standalone and cluster APIs.
- **6 new Prometheus metrics** — `operator_latency`, `pattern_matches_total`,
  `window_fill_level`, `connector_health`, `connector_events_sent`,
  `backpressure_drops`.
- **2 new Grafana dashboards** — Pipeline Detail (8 panels: latency percentiles,
  operator heatmap, pattern matches, window fill, backpressure) and Connector
  Health (3 panels: status, events sent, active streams).
- **Prometheus alerting rules** — High latency, connector unhealthy, DLQ growing,
  backpressure drops.

### Changed

- **CLI output overhaul** — Progress bars (indicatif) for simulate/run, formatted
  tables (comfy-table) for `pipelines` and `status`, colored output (owo-colors)
  for success/error/warning messages. Respects `NO_COLOR` env var.

## [0.7.1] - 2026-03-26

### Security

- **CLI API CORS hardened** — default changed from `allow_origin(Any)` to
  localhost-only (`localhost:5173`, `localhost:8080`, `127.0.0.1` variants),
  matching the cluster API's safe default. Explicit `"*"` now logs a warning.
- **SMTP TLS safety** — `builder_dangerous()` now logs `tracing::warn!` and
  supports `VARPULIS_SMTP_DANGEROUS` env var for explicit opt-in beyond the
  existing port-1025 (MailPit) guard.

### Added

- **130 connector unit tests** — added tests to 10 previously untested connector
  crates (API, Kafka, Redis, HTTP, NATS, Database, Elasticsearch, S3, Kinesis,
  Pulsar) covering config construction, error handling, and serialization.
- **8 enrichment tests** — cache insert/get, TTL expiry, stats, provider factory,
  error display.
- **5 ZDD tests** — dump truncation, to_dot multi-node, iterator debug format,
  chain iteration with 4 and 6 variables.
- **WASM CI target** — `cargo check -p varpulis-wasm --target wasm32-unknown-unknown`
  added to CI pipeline to prevent WASM compatibility regressions.
- **Nightly fuzz testing** — re-enabled cron schedule for parser, JSON, and MQTT
  fuzz targets (3 x 30 min nightly).

### Changed

- **Refactored `compile_ops_with_sequences()`** — extracted `compile_hamlet_mode`,
  `compile_sase_detection`, and `compile_pst_forecaster` into separate methods,
  reducing the function from 1,157 to ~713 lines with zero behavior changes.
- **CORS headers expanded** — CLI API now includes `x-request-id` and `traceparent`
  in allowed headers, matching the cluster API for observability consistency.

## [0.6.0] - 2026-03-08

### Highlights

Full **multi-tenant SaaS platform** with hierarchical organizations, per-tenant
isolation (PostgreSQL schemas, Kubernetes namespaces, Kafka topic prefixes), and
an onboarding wizard. The **playground** switches to native `.evt` format for a
better user experience, and the **landing page** is polished for public visitors.

### Added

#### Multi-Tenant SaaS (7-Phase Buildout)
- **Tenant hierarchy** — parent/child organizations with tree-based navigation
- **Per-tenant PostgreSQL schemas** — automatic schema provisioning and RLS isolation
- **Hierarchical RBAC** — parent tenant admins inherit access to child organizations
- **Pipeline inheritance engine** — global pipelines with per-tenant overrides and DB sync
- **Kubernetes namespace provisioning** — per-tenant namespace with resource quotas via Capsule
- **Kafka topic isolation** — per-tenant topic prefix enforcement at runtime
- **UI hierarchy support** — organization tree, pipeline badges, breadcrumbs
- **Onboarding wizard** — guided tenant setup with usage dashboard
- **API key management** — enhanced key generation and lifecycle management
- **Tenant schema middleware** — automatic schema switching per request

#### Playground Improvements
- **Native `.evt` format** — events displayed and edited in Varpulis's native event
  file format instead of JSON, with `@<time> EventType { field: value }` syntax
- **8 built-in examples** — all converted to `.evt` format with correct VPL syntax
- **EventFileParser integration** — backend uses `EventFileParser::parse()` for events

#### Landing Page & Navigation
- **Polished landing page** — own app bar with nav links, feature grid with
  Multi-Tenant SaaS card, footer with product links
- **Full-screen page routing** — landing, login, signup, playground render without
  app chrome (nav drawer, breadcrumbs)
- **Auth redirect** — unauthenticated visitors land on `/landing` instead of login

#### Infrastructure
- **Worker advertise address** — `POD_IP` and `VARPULIS_ADVERTISE_ADDRESS` env vars
  in k3d-saas worker overlay
- **Admin bootstrapping** — `--admin-password` flag for deterministic admin setup
- **Multi-tenancy architecture docs** — SVG diagrams replacing ASCII art

### Fixed

- **Playground IoT anomaly producing 0 matches** — event fields were silently
  dropped due to `#[serde(default)]` instead of `#[serde(flatten)]`; fully resolved
  by switching to `.evt` format
- **VPL examples using `&&` instead of `and`** — fraud-detection and cyber-killchain
  examples now use correct VPL logical operators
- **Parser exponential backtracking** — 10s timeout guard for malicious inputs
- **Parser bracket bomb** — reject inputs with too many unmatched open brackets
- **Pipeline visibility queries** — correct tenant scoping in pipeline list API
- **Redis connector API** — updated for redis crate 1.x breaking changes
- **GRETA Kleene propagation** — correct coefficient computation in multi-query sharing
- **Web UI auth flow** — redirect to login page instead of API key popup
- **k3d-saas admin login** — fix service routing for admin bootstrapping
- **Nightly `rustfmt` import ordering** — stable across CI environments
- **`partition_by` missing field** — added to `SlowTransactionStep` for correct partitioning
- **License audit** — allow 0BSD license for `quoted_printable` dependency
- **SVG rendering** — fix broken diagrams in authentication docs

## [0.5.0] - 2026-03-02

### Highlights

Major architecture improvements: SmartModule WASM runtime, standalone crate extraction,
VPL test DSL, comprehensive datagen tests, Raft simulation, and hardened CI across
all platforms and feature flags. All 19 crates published to crates.io.

### Added

#### SmartModule WASM Runtime
- **SmartModule host runtime** — user-defined WASM processing via `wasmtime`
- Feature-gated: `--features smartmodule`

#### Crate Extraction
- **varpulis-pst** — PST forecasting as standalone crate
- **varpulis-hamlet** — Hamlet trend aggregation as standalone crate
- **varpulis-enrichment** — Event enrichment as standalone crate
- **varpulis-simd** — SIMD acceleration as standalone crate
- **varpulis-dead-letter** — Dead letter queue as standalone crate

#### Testing Infrastructure
- **VPL-driven test DSL** — `.vpl.test` fixture files with auto-discovery
- **33 tests for varpulis-datagen** — comprehensive data generator coverage with serde roundtrip
- **Raft simulation tests** — distributed consensus testing
- **JSON Schema generation** — schema export for configuration validation
- **Cross-platform CI** — Windows and macOS test targets

#### Engine Improvements
- **EngineBuilder** — fluent API for engine construction
- **ConnectorHealth** — health monitoring for connectors
- **Debug impls** — added `Debug` to all public types (`missing_debug_implementations`)
- **Per-crate error hierarchy** — structured error types across all crates
- **Workspace lints** — 17 additional centralized clippy checks
- **cargo-semver-checks** — CI job for API compatibility validation
- **Removed backward-compat shim** — `From<String> for EngineError` removed

#### Architecture Improvements (Phases 1–4)
- **Physical query plans** — wired `PhysicalPlan` into `Engine::load_program`
- **Restructured test layout** — SASE and engine tests moved from `src/` to `tests/`
- **Performance section** — README restructured with per-layer benchmarks

### Fixed

- **Multiply overflow in timing parser** — fuzz-discovered panic when parsing extreme timing values (e.g., `@999999999999999999s`), now returns error via `checked_mul`
- **Proptest f64 range** — constrain test values to ±1e300 to avoid sum/avg overflow near `f64::MAX`
- **Instant subtraction panic** — Windows-specific panic in migration cleanup test
- **Intra-doc link** — broken link for feature-gated smartmodule module
- **Feature-gated CI failures** — fixes across nats, pulsar, cdc, federation, persistent, encryption
- **Clippy warnings** — raft feature-gated code, `ignored_unit_patterns`, `len_zero`
- **Simulate default mode** — `simulate` defaults to fast mode, `.evt` timestamp parsing fixed
- **cargo-deny and kafka** — CI failures in dependency auditing and kafka feature tests
- **GenericArray deprecation** — replaced deprecated `from_slice` with array conversion in persistence
- **Audit issues** — resolved issues #47–#57

### Infrastructure

- **crates.io publish workflow** — all 19 crates in correct topological order with retry logic and idempotent "already exists" handling

## [0.4.1] - 2026-02-27

### Highlights

Phase 3 & 4 of the cloud SaaS buildout: full authentication, database persistence,
billing integration, and distribution infrastructure for Homebrew, GitHub Actions,
and crates.io publishing. First release published to crates.io.

### Added

#### Authentication & Authorization
- **GitHub OAuth login** — browser-based login flow with PKCE
- **JWT session tokens** — stateless auth with configurable expiry
- **Auth middleware** — Warp filter for protected API routes
- **Auth store** — in-memory session management with token refresh

#### PostgreSQL Database Layer
- **User management** — create, lookup, GitHub ID linking
- **Organization support** — multi-tenant org membership with roles
- **API key management** — scoped keys with usage tracking
- **Pipeline storage** — persistent VPL pipeline CRUD
- **Usage metering** — per-org event counts and storage tracking
- **SQL migrations** — versioned schema with sqlx-migrate

#### Stripe Billing Integration
- **Subscription tiers** — Free, Pro, Enterprise with configurable limits
- **Usage-based billing** — metered event processing charges
- **Checkout sessions** — Stripe-hosted payment flow
- **Customer portal** — self-service subscription management
- **Webhook handling** — subscription lifecycle events

#### Playground & Landing Page
- **Ephemeral sessions** — sandboxed VPL execution with timeout
- **Example library** — pre-built pipelines for quick exploration
- **Landing page** — product overview with feature highlights
- **Billing view** — subscription status and usage dashboard
- **Login view** — OAuth flow with redirect handling

#### Event Generator Library (`varpulis-datagen`)
- **Fraud detection schema** — transactions, logins, device fingerprints
- **IoT monitoring schema** — sensor readings, alerts, device status
- **Trading schema** — orders, fills, market data
- **Configurable rates** — events/sec, burst patterns, seasonal variation

#### Docker Demos
- **Fraud detection demo** — end-to-end pipeline with MQTT and generated events
- **IoT monitoring demo** — sensor alerting with threshold patterns

#### WASM Parser
- **`varpulis-wasm` crate** — browser-compatible VPL parser via wasm-bindgen
- **Playground integration** — client-side syntax validation

#### Distribution
- **Homebrew formula** — `brew install varpulis/tap/varpulis` for macOS and Linux
- **GitHub Actions marketplace action** — `varpulis-check` for CI/CD VPL validation
- **crates.io publish workflow** — automated sequential crate publishing

#### Audit Logging
- **Structured audit log** — JSON-lines format with actor, action, target, outcome
- **In-memory recent buffer** — fast access to last 1000 entries
- **REST endpoint** — `GET /api/v1/audit` with filtering by action and actor
- **Auto-enabled** — writes to `data/audit.jsonl`, no configuration needed

#### Percentile Aggregations
- **`median(expr)`** — 50th percentile aggregation function
- **`percentile(expr, q)`** — generic percentile with configurable quantile (0.0–1.0)
- **`p50(expr)` / `p95(expr)` / `p99(expr)`** — convenience aliases for common percentiles
- Sort-based algorithm with linear interpolation for correctness on bounded windows

#### Outer Joins
- **`left_join(...)`** — emit when left source has an event, fill nulls for missing right
- **`right_join(...)`** — emit when right source has an event, fill nulls for missing left
- **`full_join(...)`** — emit for either side, fill nulls for missing sources
- `JoinType` enum with `Inner`, `Left`, `Right`, `Full` variants in AST

#### Encryption at Rest
- **`EncryptedStateStore<S>`** — transparent AES-256-GCM encryption wrapper for any `StateStore`
- Random 96-bit nonce per value, key from hex env var or Argon2id passphrase derivation
- Feature-gated: `--features encryption` (requires `aes-gcm`, `argon2`, `hex`)

#### SSO/OIDC
- **`AuthProvider` trait** — pluggable identity provider abstraction
- **`OidcProvider`** — generic OIDC provider with `.well-known/openid-configuration` discovery
- Supports Okta, Auth0, Azure AD, Keycloak, Google Workspace
- Feature-gated: `--features oidc` (requires `openidconnect` crate)
- `GitHubOAuth` refactored to implement `AuthProvider`

#### PostgreSQL CDC Connector
- **`PostgresCdcSource`** — change data capture via PostgreSQL logical replication
- Converts INSERT/UPDATE/DELETE WAL changes to typed Varpulis events
- Event format: `{table}.{INSERT|UPDATE|DELETE}` with column values as fields
- LSN tracking for replay positioning
- Feature-gated: `--features cdc` (requires `tokio-postgres`)

#### Advanced Connectors
- **Redis connector** — pub/sub source and sink with key prefix support
- **Pulsar connector** — Apache Pulsar source and sink
- **Federation routing** — cross-cluster event routing for geo-distributed deployments

#### SaaS Deployment
- **docker-compose.saas.yml** — complete SaaS stack (PostgreSQL, Caddy, Web UI, Prometheus, Grafana)
- **Caddyfile.saas** — reverse proxy with OAuth/API/WebSocket routing
- **Environment configuration** — `.env.example` with all required variables documented

#### Validation & LSP
- **Strict semantic validation** — connector params, stream references, type checking
- **Per-op diagnostic spans** — precise error locations for each VPL operator
- **Merge/log/print support** — LSP completions and hover for new operators
- **Unknown op error reporting** — actionable diagnostics for typos in operator names

## [0.4.0] - 2026-02-23

### Highlights

Varpulis 0.4.0 completes the production readiness audit (18/18 tasks) and rewrites
the README for clarity. All P0–P3 issues from the audit are resolved.

### Added

- **Dead Letter Queue API** — REST endpoints for DLQ inspection, replay, and purge
- **OpenTelemetry tracing** — distributed trace export via `otel` feature flag
- **Backpressure signaling** — HTTP 429 + Retry-After headers under queue pressure
- **Capacity planning guide** — sizing recommendations for CPU, memory, and storage
- **TLS documentation** — mTLS setup guide for NATS and cluster transport
- **Grafana overview dashboard** — pre-built panels for cluster health and throughput
- **Fuzzing infrastructure** — cargo-fuzz targets for parser and connectors
- **OpenAPI specification** — machine-readable API docs for 40+ endpoints
- **API pagination** — cursor-based pagination on all list endpoints
- **Coverage enforcement** — 70% minimum threshold in CI
- **CONTRIBUTING.md** — contributor guidelines and development setup
- **SECURITY.md** — responsible disclosure policy
- **Prometheus alerting rules** — 8 alert groups for production monitoring
- **Operational runbook** — incident response procedures
- **Checkpoint schema versioning** — forward-compatible state snapshots
- **Property-based testing** — proptest for parser and value types
- **Chaos test quarantine** — flaky test isolation system
- **Architecture Decision Records** — 5 ADRs documenting key design choices
- **Performance regression CI** — 10% threshold gate on benchmarks
- **Binary serialization** — MessagePack option for checkpoint/wire format
- **SLO/SLI definitions** — 9 SLOs with PromQL queries

### Changed

- Comprehensive dead code removal across workspace
- Queue pressure ratio metric for backpressure decisions
- README rewritten: removed adversarial competitor comparisons, standalone performance framing

### Fixed

- Parser backtracking on malformed `within` clauses
- SVG rendering in documentation (bidirectional arrows, split box visibility)
- STATUS.md accuracy (metrics aligned with actual codebase counts)
- SQL table name sanitization for database connector

## [0.3.0] - 2026-02-12

### Highlights

Varpulis 0.3.0 is a major feature release introducing **PST-based pattern forecasting**,
**ONNX model inference**, **NATS transport**, **MCP server for AI-assisted development**,
and extensive **security hardening**. The engine moves from HTTP/WebSocket to NATS for
cluster communication and adds Raft-based high availability.

### Added

#### PST Pattern Forecasting
- **`.forecast()` operator** — predict future pattern completions using Prediction Suffix Trees
- **Pattern Markov Chain** — online-trained variable-order Markov model from SASE NFA structure
- **Built-in variables** — `forecast_probability`, `forecast_time`, `forecast_state`, `forecast_context_depth`
- **Configurable parameters** — confidence threshold, prediction horizon, warmup period, max tree depth
- **Sub-microsecond prediction** — 51 ns single-symbol, 105 ns full distribution

#### ONNX Model Inference
- **`.score()` operator** — run ONNX models inline in VPL pipelines
- **ort runtime integration** — CPU inference with configurable thread count

#### NATS Transport
- **NATS connector** — publish/subscribe event transport (In/Out)
- **NATS cluster transport** — replaces HTTP/WebSocket for coordinator-worker communication
- **JetStream support** — durable subscriptions with at-least-once delivery

#### MCP Server
- **Model Context Protocol** — AI-assisted VPL pipeline development
- **Tools, resources, prompts** — structured API for LLM-driven pipeline authoring

#### HA Cluster Hardening
- **Leader forwarding** — workers forward writes to current Raft leader
- **Stale reconciliation** — automatic state sync on leader change
- **K8s Lease election** — high-availability leader election for Kubernetes deployments

#### Security Hardening
- **mTLS** — mutual TLS for NATS and cluster transport
- **RBAC** — Admin/Operator/Viewer roles with multi-key file support
- **Resource limits** — 1024 fields, 256 KB strings, depth 32 per event
- **Secrets zeroization** — API keys and credentials cleared from memory on drop
- **Rate limiting** — token bucket per-IP with configurable burst and bounded tracking

#### Resilience
- **Circuit breaker** — Open/HalfOpen/Closed state machine for connector failures
- **Dead letter queue** — failed events captured for inspection and replay
- **Exactly-once Kafka delivery** — transactional producer with idempotent writes

#### Additional Features
- **External connector enrichment joins** — enrich events from database/API lookups
- **Hawkes process** — self-exciting point process for burst detection
- **Conformal prediction** — distribution-free prediction intervals
- **LSP go-to-definition and find-references** — code navigation in VS Code
- **Web UI forecast visualization** — real-time forecast probability charts
- **Web UI monitoring dashboard** — cluster health and per-pipeline metrics

### Changed

- SASE+ engine throughput improved 15–40% (run management, match extraction)
- Pipeline allocation reduced 10–25% (fewer intermediate allocations)
- Kafka batch delivery throughput improved 10x+ (batched `FutureProducer`)
- Cluster transport migrated from HTTP/WebSocket to NATS
- Raft consensus upgraded to openraft 0.9

### Fixed

- Forecast op ordering — inserted at correct VPL position instead of end of ops list
- NFA transition mapping — use next state's event type for symbol labels
- Early exit bypass — skip Sequence early exit when Forecast op follows
- Parser backtracking on edge cases found by fuzzing

## [0.2.0] - 2026-02-10

### Highlights

Varpulis 0.2.0 is a major feature release introducing **distributed cluster mode**,
a **full web UI**, the **Hamlet multi-query aggregation engine**, and extensive
runtime performance optimizations. A live public demo is available at
[demo.varpulis-cep.com](https://demo.varpulis-cep.com).

### Added

#### Cluster Mode & Distributed Execution
- **Coordinator + Workers architecture** — deploy pipeline groups across multiple
  workers with automatic placement and health monitoring
- **Pipeline groups** — bundle related pipelines with routing rules for event
  distribution across named pipelines
- **Connector management API** — create, list, and delete managed MQTT and Kafka
  connectors at runtime via REST
- **Event injection API** — inject test events into pipeline groups via
  `POST /api/v1/cluster/pipeline-groups/{id}/inject` with output event capture
- **Worker registration** — workers self-register with the coordinator via
  `--coordinator` and `--advertise-address` flags
- **Health sweeps** — coordinator monitors worker heartbeats and reports status
- **VPL validation endpoint** — `POST /api/v1/cluster/validate` returns parse
  errors and semantic diagnostics with line/column positions

#### Web UI (Vue 3 + Vuetify 3)
- **Pipeline editor** — Monaco-based VPL editor with syntax validation, auto-save,
  and deploy-from-editor workflow
- **Pipeline management** — deploy, teardown, and monitor pipeline groups with
  per-worker placement visibility
- **Connector management** — create/delete MQTT and Kafka connectors with
  topic configuration
- **Event tester** — inject events, view output events, and browse injection
  history with JSON formatting
- **Real-time metrics** — live events/sec, processing latency, and stream counts
  via WebSocket push
- **Grafana integration** — embedded Grafana dashboard at `/grafana/` with
  Prometheus data source

#### Hamlet Multi-Query Aggregation Engine
- **Hamlet algorithm** — shared computation across overlapping Kleene patterns
  with graphlet-based snapshot propagation (3x–100x speedup vs ZDD baseline)
- **Automatic sharing detection** — `setup_hamlet_sharing()` identifies overlapping
  patterns across queries and enables shared processing
- **Trend aggregation operator** — `trend_aggregate` VPL syntax for declaring
  multi-query trend computations
- **PropagationCoefficients** — O(1) Kleene count computation via
  `coeff * snapshot + local_sum`

#### VPL Language Enhancements
- **Semantic validator** — two-pass analysis catches undefined streams, events,
  connectors, and type mismatches at compile time
- **`count_distinct` aggregation** — both `count_distinct(field)` and
  `count(distinct(field))` syntax supported
- **Constant folding** — compile-time evaluation of constant expressions in the AST
- **Loop expansion** — `for` loops in VPL declarations expanded at parse time
- **`emit` statement** — explicit output field selection for stream results
- **`.process()` operation** — user-defined processing logic in stream pipelines
- **Unified stream syntax** — removed `from` keyword, all streams use `=` assignment

#### Connectors
- **Managed MQTT connector** — shared connection per connector with separate
  source/sink event loops and per-worker unique client IDs
- **Managed Kafka connector** — `FutureProducer` with configurable topic routing
- **AWS Kinesis connector** — stream ingestion and output
- **AWS S3 connector** — batch file source/sink
- **Elasticsearch connector** — document indexing sink

#### Multi-Tenant SaaS Infrastructure
- **Tenant isolation** — per-tenant pipeline quotas, rate limiting, and usage tracking
- **State persistence** — tenant and pipeline state survives restarts
- **Context-based execution** — multi-threaded stream isolation with cross-context
  forwarding and session windows
- **Exactly-once checkpointing** — snapshot-based recovery for stateful operators
- **CORS support** — browser-based API clients

#### Deployment
- **Docker Compose stack** — full demo with Caddy, Prometheus, Grafana, MQTT,
  Kafka, Zookeeper, and auto-setup
- **Helm chart** — Kubernetes deployment with coordinator and worker StatefulSets
- **Public demo** — [demo.varpulis-cep.com](https://demo.varpulis-cep.com) on
  Hetzner with Cloudflare TLS

### Changed

#### Performance Optimizations
- **Event data structures** — `Arc<str>` for event types and field keys,
  `Box<str>` for string values, `FxBuildHasher` for all hash maps
- **Value enum** — boxed Array/Map variants reduce enum size; consistent
  Hash/PartialEq for Float
- **Columnar storage** — SIMD-optimized aggregation buffers for batch processing
- **SASE+ engine** — `swap_remove` for O(1) run removal, `mem::take` to eliminate
  cloning, non-blocking context dispatch
- **Sync pipeline** — skip output rename, preload batch size 1000 → 10000,
  zero-clone event draining
- **Event parsing** — `split_fields()` returns `Vec<&str>` (zero-alloc),
  `with_capacity_at()` skips `Utc::now()`
- **Multi-worker scaling** — round-robin event distribution with join key inference

#### Metrics & Observability
- **Prometheus integration** — per-stream processing counts, latency histograms,
  active stream gauges, and output event counters
- **Single-event instrumentation** — `process()` path (used by MQTT connector)
  now records Prometheus metrics, not just `process_batch()`
- **Grafana dashboard** — pre-configured panels for throughput, latency, and
  stream activity

### Fixed

- MQTT client ID collisions between workers causing infinite reconnection loops
- Monaco editor freezing on New/Open due to double `setValue` calls
- Editor not reloading pipeline on keep-alive reactivation
- Input vs output event categorization in editor stream panel
- Pipeline names showing UUIDs instead of human-readable names in metrics
- Grafana metric name mismatch (`_total` suffix)
- Event injection returning `success: undefined` due to response field mismatch
- `count_distinct` not dispatched when written as `count_distinct(field)` syntax
- Caddy DNS cache going stale after container recreation
- MQTT sink publishing to wrong topic (appending event type)
- FIFO ordering for batch event processing
- Needless borrows flagged by Clippy in SASE engine

### Benchmarks

#### Hamlet vs ZDD Multi-Query Aggregation
| Queries | Hamlet | ZDD Unified | Speedup |
|---------|--------|-------------|---------|
| 1 | 6.9 M/s | 2.4 M/s | 3x |
| 5 | 2.8 M/s | 398 K/s | 7x |
| 10 | 2.1 M/s | 122 K/s | 17x |
| 50 | 0.95 M/s | 9 K/s | 100x |

## [0.1.0] - 2026-02-02

### Added

- Initial release
- VPL (Varpulis Pipeline Language) parser and AST
- GRETA-based CEP runtime with SASE+ pattern matching
- Kleene patterns with `within` and `partition by` clauses
- Windowed aggregation (`count`, `sum`, `avg`, `min`, `max`, `stddev`, `first`,
  `last`, `ema`)
- Sequence detection with `followed_by` operator
- MQTT source/sink connectors
- CLI with `run`, `simulate`, `check` commands
- ZDD-based multi-query optimization (research baseline)

[Unreleased]: https://github.com/varpulis/varpulis/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/varpulis/varpulis/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/varpulis/varpulis/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/varpulis/varpulis/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/varpulis/varpulis/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/varpulis/varpulis/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/varpulis/varpulis/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/varpulis/varpulis/releases/tag/v0.1.0
