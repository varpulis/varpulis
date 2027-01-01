# varpulis-engine

The Varpulis complex-event-processing engine as a library for a process that
has **no async runtime**: no tokio, no broker client, no HTTP server. Compile a
VPL program, feed it events, publish what comes out on whatever bus you
already run.

```rust
use varpulis_engine::Program;

let mut program = Program::compile(r#"
    event SmbConnect:
        host: str
        target: str

    event ServiceStart:
        host: str
        image: str

    stream LateralMovement = SmbConnect as smb
        -> ServiceStart where host == smb.target as svc
        .within(2m)
        .emit(rule: "lateral_movement", from: smb.host, to: svc.host)
"#)?;

for payload in my_bus.next_batch() {
    for emit in program.feed_json("SmbConnect", &payload)? {
        my_bus.publish(emit.sink.as_ref().and_then(|s| s.topic.as_deref()), emit.to_json());
    }
}
```

[`examples/host.rs`](examples/host.rs) is a whole host in one file, driven by
lines of JSON: it loads a program, feeds it, moves its clocks, and carries its
state over a restart. It answers each line with what the program emits, so it
also tries a rule from a script, in any language.

## What you get

- **`Program::compile` / `Program::check`** — parse and load, with every
  rejection the CLI's `varpulis check` would give.
- **`Program::connectors` / `Program::sources` / `Program::sinks`**: the
  program's `connector`, `.from()` and `.to()` declarations, for the host to
  connect, subscribe and publish. Nothing here opens a socket. A connector's
  parameters may hold a credential: keep them out of the logs.
- **`Program::streams` / `Program::graph`**: the names of the program's
  streams, and their sources and operators as a graph, for a host that shows
  them.
- **`Program::feed` / `feed_json` / `feed_batch`** — events in, `Emit`s out.
  Time is **event time**: a payload's `@timestamp` (or else its `timestamp`,
  or else its `ts`) is the event's time, so a replay reproduces the same
  emits.
- **`Program::feed_json_with_time`**: `feed_json` with a time the host
  knows for the payload, such as when the log that carried it wrote it.
  `TimeHint::Fallback(t)` comes after the payload's time fields: an event
  with no time field takes `t` instead of its arrival time, so a backlog
  keeps its order and spacing. An event whose time fields hold no time in
  an accepted form takes `t` too, and is counted in
  `times_unreadable_replaced`. `TimeHint::Override(t)` is the time whatever
  the fields hold. The hint costs no second reading.
- **`Program::feed_json_at` / `feed_at` / `tick_at`**: for a live host, which
  knows when each event came: when its bus stored it, say. An event is never
  read at a time later than its arrival, whatever clock stamped it ([The time of
  an event](../../docs/language/syntax.md#the-time-of-an-event)); one more than a
  minute ahead counts in `losses().times_ahead`. An event with no time takes its
  arrival. Under an idle grace, silence is counted on the arrivals (see [A live
  host](#a-live-host)).
- **`Program::event_types`**: the types the program reads and does not make, in
  the order its streams read them. The names of its streams are not there, nor
  a type that one of them (`.emit as`) or a timer makes: an event fed under
  such a type is read all the same. A host compares them with what it feeds.
- **`Program::read_json`**: the event of a payload that says its own type,
  for a host that has no type to give, or that feeds several payloads
  together with `feed_batch`. It feeds nothing. The events that a program reads,
  here and in `feed_json`, share the field names and the short texts that come
  again; those that a host reads one by one with `event_from_json` share none,
  and take more memory in a window.
- **`Emit::to_json`** — the payload to publish,
  `{"event_type", "timestamp", …fields}`.
- **`Emit::sink`**: the `.to()` that took the event, with its connector, the
  topic of this event and the other parameters. A stream gives one `Emit` for
  each of its `.to()`s and each event that reaches it, so an event that two of
  them take is published twice. It is `None` for a result that goes by no
  `.to()`: the host decides where that one goes, if anywhere.
- **`Program::end_of_input`** — close open windows, for bounded input.
- **`Program::snapshot` / `restore` / `reach`**: the state as bytes, and put
  back in a program compiled from the same source, by this version of the engine
  or a later one: an earlier one can refuse it. All of a snapshot is put
  back, or nothing: one that holds something the program has no place for, a
  match of a pattern that has other steps, an event of a window of another
  length, of a join by another key or of a stream that is not there, is refused.
  The error names the stream, and says of a window or of a join what it was and
  what it is. What can change between the two: a condition, `strict` before a
  step or before `all` (not after `all`: that snapshot is refused), a `.not()`,
  an `.emit()`, an aggregate, a constant, the selection mode of a pattern
  (`.strict()`, `.stnm()`, `.stam()`) or its emission mode (`.each()`,
  `.longest()`, `.subsets()`), `.latest()`, a `.within()`, the period of a timer, the
  `.watermark()` or the `.allowed_lateness()` of a pattern or of a window, a
  stream added, a rule that holds nothing, removed or changed; what has been let
  in, and what a stream has given, stays as it was. What was begun goes on,
  until the deadline it had, under the program as it is now; a match that holds
  an event which a `.where()` after the pattern refuses is dropped. `reach()` is
  how far back the events go that the program can still need, where they come in
  order within their type, or late by no more than the `.watermark()`. A host
  whose snapshot is refused, or lost, feeds again what it kept of that length,
  and of how much later its events can come, each event with the arrival it had;
  under an idle grace, the last event that each type gave before those too,
  however far back. It drops what comes out of them, and has the state back.
- **`Program::set_trace` / `take_trace`**: the streams that read each event,
  whether each gave a result, the open runs of its pattern and what it emits,
  for a host that explains a rule.
- **`Program::losses`** — what the program let go of without an error:
  pattern runs not opened because a pattern was at its cap, or that made room
  there and could still have found their next event (`runs_dropped`), events a join
  let go of at 1,000 of a key, while a match
  could still take them (`join_events_evicted`), events an `and` let go of
  at 20 waiting in a run, while an operand could still take them
  (`and_events_evicted`), events a `.where()`
  discarded because its predicate
  had no value (`filters_without_value`), evaluations cut because a
  user-function call nested more than 256 deep (64 in WebAssembly), because
  they went past their budget of steps or bytes or past what their input
  event had left, or because a list or map nested past 64 levels, and matches
  past what their input event had left (all in `calls_cut`), values left out of
  an `.emit()` or an aggregate because their expression had none
  (`values_left_out`),
  events a `.to()` did not give because the topic it computes had no value
  on them (`outputs_without_topic`: each is an output that goes nowhere),
  events stamped more than a minute after they came, and read when they came
  (`times_ahead`),
  statements of a function body that decided on a value they lacked (an
  `if`, an `elif` or a `while` whose condition did not hold for want of a
  value, a `for` over a range whose bound had no value as an integer or
  over a value that was not a list, a map or an integer, a `:=`, a `var`, a
  `let` or a `const` whose value had none: `statements_without_value`),
  timer periods skipped
  because the clock jumped past them (`timer_periods_skipped`), events
  a sequence's open run did not take because they are stamped before the
  run's latest event (`sequence_steps_out_of_order`), events a stream read
  before what was due before them, once as many as may were waiting
  (`events_read_early`), events that a closure took past the twenty that it
  lists, where what comes after it asks each of its events
  (`closure_events_unasked`), runs of a sequence that came behind others and went
  on, or ended, without all that was to come to them, for want of room or because an
  event came late
  (`late_runs_cut`: a program keeps about 100,000 events, and 10,000 for a step,
  several times the first where the types are read one after another; at the
  maximum of open runs, one that waits past its deadline gives its match before what
  could still forbid it, or go into its closure; past the twenty events that it
  lists, a closure that a late event ends can keep some that came after that one; and
  what leaves a closure for a late `until` can be in no run),
  Windows events that streams read by
  two names and that took one (`events_by_one_name`), and JSON payloads
  that hold more than an event can (1,024 fields, texts of 262,144 bytes,
  lists of 10,000 elements, 32 levels), whose event came in without the
  rest (`inputs_cut`). Counted since the `Program` was
  built, across restores. Publish them; each is a detection that may have
  been missed.
- **`Program::waiting` / `set_max_waiting` / `set_idle_grace`**: a stream reads
  what it is given in time order, so an event waits while a window or an
  absence above the stream can still give it something dated before that event:
  `Burst as b -> Success as s` reads a success once the minutes that end before
  it are counted. What closes a window is the next event of the types that feed
  it. A live host sets an idle grace ([A live host](#a-live-host)): without one,
  what waits for a type that has gone quiet waits until the clock of that type
  moves. `waiting()` gives, for each stream, how
  many events wait, since what time and for which type: publish it. At most
  10,000 wait for a stream, or as many as `set_max_waiting` says; past them the
  stream reads on without waiting, and counts in `losses().events_read_early`.
  The event that ends a wait has all that waited read in its call.
- **`CompileOptions::eval_budget` / `Program::set_eval_budget`** — what
  each evaluation of the program may spend: 1 000 000 steps (a node of an
  expression, a statement, a condition of an `if` or an `elif`, a loop
  pass, a call, an element a built-in function or the nesting check works
  through, 256 bytes read, hashed, compared or copied, a byte that
  `regex_match` searches) and 64 MiB of values
  built, by default (`EvalBudget::DEFAULT`). One that goes
  past it is cut and counted in `calls_cut`; a top-level variable whose
  initial value is cut refuses the program. `CompileOptions::event_budget`
  and `Program::set_event_budget` set what one input event (an event fed,
  a window time closes, or the matches a pattern's absences complete at
  once) may spend across all the evaluations it causes: 128 000 000 steps,
  and 256 MiB of emitted events, the values in their fields included, and
  of the copies of events held until it is done, by default
  (`EvalBudget::EVENT_DEFAULT`). The events a window gives bring 5 000 steps
  and 2 KiB more each, but for those that the input event put there itself. An
  evaluation starts with the lesser of its own budget and what its input event
  has left. A copy past the bytes its input event has left is not made, and
  counts in `calls_cut`.
- **`Program::compile_with` / `next_deadline` / `fire_due`**: `timer()`
  sources, on a clock the host names at load. `Program::compile` refuses a
  timer (E102): nothing would fire it. Compile with
  `CompileOptions::new().timer_clock(TimerClock::Host)`, then
  `next_deadline()` is when a timer is next due and `fire_due(now)` fires
  what is due at `now` and returns what that emits. The first call starts
  the schedules (`timer(p, initial_delay: d)` fires first at `now + d + p`,
  then every `p`). With `TimerClock::EventTime` every event fed moves the
  timers' clock too, and a timer due at or before an event's time fires
  before it, so a replay fires the same timers in the same places.
  A clock that jumps several periods fires a timer **once**, for the latest
  deadline reached, and counts the others in `losses().timer_periods_skipped`;
  the next deadline stays on the schedule, so a late host never makes it
  drift. A timer's event is never late for a `.watermark()`. A snapshot
  keeps the timers' clock, and the period and the next deadline of each: a
  timer that has another period in the program that restores it starts its
  schedule at that clock. `fire_due` refuses a
  time outside the years 1677 to 2262 (`Error::Time`), and a timer whose next
  deadline would be past 2262 does not fire again. An event fed with a time
  outside those years, from its payload or stamped by the host, has no usable
  time: it is marked `@time_unreadable` and counted in
  `losses().times_unreadable`.
- **`Program::max_runs` / `set_max_runs`** — the cap on concurrent runs of
  each pattern, 10 000 by default. A partitioned pattern applies it to each
  partition, so its memory grows with partitions × `max_runs`. At the cap,
  the runs past their `within` make room, but for those whose next event is on
  its way. Where none can go, no new run is opened. A partitioned pattern keeps
  at most `max_runs` runs past their `within` in all.

## A live host

In event time alone, nothing happens until an event says so: the window of a
source that has gone quiet stays open, and "no payment within 30 minutes" waits
for the next payment. A live host tells the program three things more.

```rust
program.set_idle_grace(Some(Duration::from_secs(60)));
loop {
    let emits = match my_bus.next_message(Duration::from_secs(1)) {
        // When it came: the time the bus stored it.
        Some(m) => program.feed_json_at(&m.event_type, &m.payload, TimeHint::None, m.stored)?,
        // The bus says that nothing is left to read: the time it is.
        None if my_bus.pending()? == 0 => program.tick_at(Utc::now())?,
        None => continue,
    };
    publish(emits);
}
```

- **An idle grace.** A type that has sent nothing for that long has its event
  time move on with the time that goes by, less the grace. Take it longer than
  the time an event spends on its way.
- **The arrival of each event.** A type is silent from the arrival of its last
  event, to that of the event at hand. What the silence has closed by then comes
  out before the event is read. So a backlog, read at once after an outage, gives
  what the live run would have given, and a program restored from its snapshot,
  which keeps the arrivals, goes on with each silence where it stood. The arrivals
  are all on one clock, that of the bus or of the host, never on the sender's: a
  Kafka record carries its producer's time, unless its topic is set to
  `LogAppendTime`.
- **A tick when nothing comes**, with the time on the clock of the arrivals, once
  every event that came before is fed: the bus says that nothing waits. None
  while the bus is away, nor after a restart before what came meanwhile is read:
  a type with an event left to read is silent for the program. How often changes
  when a result comes out, and nothing else.

Give every event with its arrival, in the order they came. Where the bus has
partitions, merge them by arrival: a program that reads one to its end is told
that the types of the others were silent meanwhile. An event that came before
the last, or is delivered again, moves nothing back.

A host that knows no arrival calls `feed_json` and `tick`: an event comes as it is
fed, by the clock of the machine, and silence counts again from a restore. With
no grace either, only the times of the events count: that is a replay.

## What the engine refuses

The language is wider than this engine. These parse, and are refused at
compile time with a code instead of being loaded and skipped:

| Construct | Code |
|---|---|
| `import "file.vpl"` | E100 |
| `context`, `.context()` | E101 |
| `timer()` compiled without a timer clock, or whose period or delay is not a duration literal, or a zero period | E102 |
| `.enrich()` | E103 |
| `.alert(webhook: ...)` | E104 |

Not in the language either: `wait`/`at` timers, a `match` expression,
`try`/`catch`. A sequence is `A -> B`, which goes on with the first B;
`A -> each B` goes on with every B, and `A -> strict B` takes a B that is the
very next event, or the match is over; `A -> all strict B` takes Bs that follow
each other; `A -> all B until C` takes no B once a C has come. An absence is `A -> NOT B`, with
`within 5s` on the line below, in a `pattern` declaration, where `A and B`
(both, in either order) and `A or B` (either) combine steps too.

## What you do not get

Connections, checkpointing, a server, a cluster. The engine's state is in the
`Program`; snapshotting and resuming it is the host's contract (Vejas
ADR-0031 describes one).

## The guarantee

```
cargo tree -p varpulis-engine
```

names no `tokio`, `reqwest`, `axum`, `async-nats`, `rdkafka` or `arrow`.
`scripts/check-engine-deps.py` asserts it on every pull request, because a
dependency that pulled one of them in would compile without a word and undo
the reason this crate exists.
