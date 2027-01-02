# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.13.0] - 2027-01-02

Rules that read several logs hold when one of them comes late, and the command
runs a program over a live log. For a set of Sigma rules, take this version with
version 0.5.0 of the [Sigma converter](https://pypi.org/project/pysigma-backend-varpulis/).

Programs written for 0.12 load as they are, and this version reads the snapshots that
0.12 wrote. To go back to 0.12.0 from here, start a program that has an `and` between
steps without its snapshot: that version may refuse it.

### Added

- **`varpulis run`**: a program over the events that come on the standard
  input, one JSON object per line, each alert printed as it comes. `tail -F
  app.jsonl | varpulis run -p rule.vpl` watches a log with nothing else to
  install. `--state <file>` keeps what is open from one run to the next
  ([reference](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/reference/cli-reference.md)).
- `varpulis simulate` says at its end, on stderr, how many events of JSON lines
  have none of the fields a time is read from, and what time they took.
- A Windows event that names no type is read by the name of its log too,
  `WindowsSecurity` or `WindowsSystem`, when the program reads that name from
  outside and not the event's own (`WinEvent5145`): `simulate`, `run`, the Python package,
  the browser build and `Program::read_json`. Where the program reads both, the
  event takes its own, and `LossCounters::events_by_one_name` counts it
  ([reference](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/reference/cli-reference.md#json-lines)).
- `varpulis simulate` and `varpulis run` say at their end, on stderr, which of
  the types the program reads had no event, and which types of their input it
  does not read. `Program::event_types` in `varpulis-engine` gives the types a
  program reads and does not make.
- `Program::read_json_at` in `varpulis-engine`: an event read from a payload
  that names its own type, or takes the one the host gives, with the time it
  came.
- `.latest()` on a stream that finds a pattern: an event gives one match at most, the one
  that began last of those that it completes. Three logons on a host and a service
  installed there give one alert, with the last logon. In a sequence whose steps each
  take one event, without `each` or `strict`, or are an `and` of such steps, the events that
  end a match are the same however late each source is.
  It goes with every selection and emission mode, and is refused (E094) where it cannot
  keep the match that is meant. A flood of logons past the 10,000 open runs of a key
  leaves the last ones open.
  [One Match per Event](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#latest-one-match-per-event).
- `each` before a step of a pattern, `A -> each B`: every B that follows continues the
  match, by itself, where `A -> B` goes on with the first. A login and three transfers of
  its user give three alerts, and `Login as l -> each Download as d -> Upload where file ==
  d.file` finds the upload of each download. It stands before one event, after a step, an
  absence or a closure, and past the first step of an alternative of an `or`. Elsewhere it is
  refused, and before a group in parentheses, with what to write. An event type called `each`
  is still one.
  [Every Event That Follows](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#every-event-that-follows-each).
- `strict` before a step of a pattern, `A -> strict B`: the event that comes right after the
  one just taken, among those that the pattern reads in the match's key, fits the step, or the
  match is over. The other steps take the next event that fits them. An event type called
  `strict` is still one.
  [The Very Next Event](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#the-very-next-event-strict).
- `strict` on either side of a closure's `all`: in `A -> strict all B` the first
  B comes right after the A, in `A -> all strict B` each next B comes right
  after the one before it, and `strict all strict` says both. After `all
  strict`, the first event that the closure does not take ends the closure, not
  the match. [In a closure](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#in-a-closure).
- `until` after a closure, `A -> all B until C -> D`: the closure takes no B once a C has come,
  and the run goes on. It keeps out of a closure what comes after an event that closes it, as
  in `all FileRead as read until ScreenLocked`.
  [Until an Event](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#until-an-event-until).
- A path written as JSON has it, `"C:\\Windows\\cmd.exe"`, gives a warning where
  a condition compares with it or looks for it (W064): a string has no escapes,
  so it holds each backslash twice and no path does. The warning has the text to
  write.
- The engine as a Python package, in `crates/varpulis-python`: a program takes
  events as `dict`s or JSON and gives its results as `dict`s, on the time of
  the events or, with `live=True`, on the clock of the machine; its state goes
  out and back in as bytes. A time without a time zone is refused, and what a
  program logs goes to the `logging` logger `varpulis`. One package for each
  system serves every CPython from 3.10 on. It is built from the sources for now.

### Changed

- The step after a closure ends it at its own time. In `A -> all B -> C`, where the log of the
  Cs is read behind that of the Bs, the Bs stamped after a C leave the match, as they do for an
  `until`. The C stays hidden, and counts in `sequence_steps_out_of_order`, where the pattern makes
  something of what was read meanwhile, as `all strict B` does, and an absence, a `strict` or another
  step that takes Bs past the C. `late_runs_cut` counts a run that cannot tell which events leave,
  past the twenty that a closure lists, and one where those that leave for an `until` are in no run.
  [Timeout Handling](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#timeout-handling).
- A pattern with an `and` gives the matches of time order whichever of its sources is
  read behind the others, as a sequence of steps does: alone, after a step, before one,
  or before an absence at the end. In `A and B`, an event read late finds the first
  partner after it, though that one was read before. A run takes nothing stamped before
  the event that opened it, as long as the pattern keeps that one: such an event opens a
  run of its own. An `and` keeps
  nothing where the type that comes first decides what an operand takes: one that takes
  either of two types, or two operands for one type, the first of which reads a sibling
  that the second does not.
  [Timeout Handling](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#timeout-handling).
- Once 64 open runs wait for a type alone, an event visits only those that wait for its
  type: runs that wait for a step that compares nothing with an earlier event, and for
  operands of an `and` that holds no event for later.
- `late_runs_cut` counts a run that gives its match before its time at the maximum of open
  runs: one that waits past its deadline for an absence, or in a closure that ends the
  pattern, because its events came behind others of their type. An event read later could
  have forbidden that match. It counts a run too whose closure, past the twenty events that
  it lists, ends at an operand of the `and` after it that comes late, or at the event of its
  `until`: of the others the closure knows the last alone.
  [Timeout Handling](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#timeout-handling).
- At the maximum of open runs, an event that many open runs take into an alternative of
  an `or` is read in less time. The matches, their order and the counters are the same.
- `varpulis simulate` reads its file as it goes. Whatever the size of the file,
  a run holds in memory what the program keeps open and up to 16 MiB of results
  (more wait in a temporary file); it takes less time too. It prints the results
  at the end of the file and, as before, none of a file that has a line it
  cannot read.

### Fixed

- After a restore in a program whose condition on a closure has changed, a closure beside an
  `and` goes on when every event that it held is set apart, and after a second restore no
  event gives its match twice. A snapshot that holds such a run has one field more; what is
  written of any other is the same.
- After a restore in a program whose condition on a closure has changed, a run goes on with
  the events that the new condition takes, in a pattern with `partition by` as in one without.
  In one without, where the condition holds a field equal in them, as `where host == "web1"`
  does, a run that began with an event that it would not take now takes no more: the next one
  opens a run. What is asked of the last event of the closure, by the next event, an absence or
  an `until`, is asked of the last that the new condition takes.
- A closure before an `and`, `A -> all B -> (C as c and D where k == c.k)`, holds the events
  that came before the first event that the `and` takes. A D that waits for its C ends
  nothing: the closure goes on beside it. A trend and `all strict B` end at the first event
  that waits, and so does a closure of which an operand, an absence before the `and` or a
  `.not()` reads a field that can differ from one of its events to the next. An earlier
  version refuses a snapshot taken once a closure has gone on so, and reads the others.
  [Where a closure ends](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#kleene-plus-all).
- An absence that reads each event of a closure forbids its event to those that it names
  alone, in the alternatives of an `or` as elsewhere: in `A -> all B as b -> NOT X where
  v == b.v -> ((C as c and D where w == c.w as d) or E)`, an X read after a D leaves each B,
  the one that it names too, its match with that D. An alternative that is complete ends the
  run before the `or`, and the others: an event that it had let go goes on in those that have
  begun, until their `within` passes.
  After a restart with a rule whose closure asks something more of its events, each of those
  that it took before has at most one match through an `or`.
- A trend whose starting step follows an absence, `A -> NOT X -> B -> all C.increasing(v)`,
  keeps the base that it has once a forbidden event has come. A snapshot of an earlier
  version does not hold that one has: its open runs go on as though none had.
- A trend after two absences or more in a row, `B -> NOT Y -> NOT Z -> all C.increasing(v)`,
  starts from the last B before its first point, as it does after one.
- A program put back from a snapshot gives no match of a trend that the program that
  never stopped does not give, where an event comes too late for the login, say, that
  waits for it.
- After a trend, an event that `each`, or an alternative of an `or`, takes beside it is for
  the trend one that it does not take. In `A as a -> all B.increasing(x) where k == a.k ->
  each A`, an A of another key opens the run of its own; in a pattern that starts with its
  trend, it becomes the base of a trend that has no first point; and the A that completes
  `((D -> A) or C)` begins the next trend of its key.
  At the bound of open runs the copy takes the place of its run: an A that begins the next
  trend then finds no room, and counts in `runs_dropped`.
  [One run per trend](https://github.com/varpulis/varpulis/blob/v0.13.0/docs/guides/sase-patterns.md#one-run-per-trend).

## [0.12.0] - 2026-12-27

Varpulis 0.12 is an engine: a library (`varpulis-engine`), a command
(`varpulis`), a language server and a browser build. It reads a program and its
events and gives what comes out. The server, the cluster, the web UI and the
connectors of 0.11 are not in it ([ADR-008](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/adr/008-engine-only-platform-retired.md)):
a host brings the events. [Vejas](https://github.com/cpoder/vejas) is such a host.

Programs are held to what they say. Some that loaded on 0.11 are refused, with
the reason, and some results change.

### Coming from 0.11.0

**Run `varpulis check` on each program before you deploy it.** It names the line
and what to write.

What is not in this version, and what takes its place:

- **The server, the cluster, the coordinator and `varpulis run`**: a host that
  owns the bus runs the engine. For files, `varpulis simulate -p program.vpl -e
  events.evt`.
- **The connectors**: the program's `.from()` and `.to()` are read by the host,
  which opens the connections ([what the host reads](https://github.com/varpulis/varpulis/blob/v0.12.0/crates/varpulis-engine/README.md#what-you-get)).
- **The web UI, the SaaS features, the MCP server, the container images and the
  Homebrew formula**: nothing in this repository replaces them.
- **The `varpulis` meta-crate**: depend on `varpulis-engine`, and install the
  command from `varpulis-cli`.
- **The asynchronous engine** of `varpulis-runtime`
  ([what a user of the crate changes](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#removed-breaking-the-asynchronous-engine)).

These crates stay on crates.io at 0.11.0 and get nothing more: `varpulis`,
`varpulis-actors`, `varpulis-cluster`, `varpulis-connector-api`,
`varpulis-connectors`, `varpulis-connector-cdc`, `-database`, `-elasticsearch`,
`-http`, `-kafka`, `-kinesis`, `-mqtt`, `-nats`, `-pulsar`, `-redis`, `-s3`,
`-slack`, `-splunk`, `-syslog`, `varpulis-datagen`, `varpulis-db`,
`varpulis-dead-letter`, `varpulis-enrichment`, `varpulis-mcp` and
`varpulis-pst`.

The refusals you are likely to meet first:

- **Names**: a name that no event holds, an unknown function, or one name for
  two things is refused ([what has no effect](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-what-a-program-writes-has-an-effect-or-it-is-refused)).
- **Joins**: a join needs `.window()`, `.on()` names one key field for each
  source, and an outer join has two sources ([what a join refuses](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/reference/joins.md#what-a-join-refuses)).
- **Windows**: a window of zero length, a slide longer than its window, and an
  argument that the operator does not read are refused
  ([what is read at load](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-what-is-read-at-load-is-honoured-as-written-or-refused)).
- **Conditions**: a condition that is neither true nor false, and an operation
  on two values that it does not take, are refused.
- **Patterns**: a pattern that ends with `NOT B` needs a `within`.
- **Methods**: `.forecast()`, `.trend_aggregate()`, `.distinct()`, `.limit()`
  and `.first()` are refused.
- **Other constructs**: `import`, `context`, `.enrich()` and
  `.alert(webhook:)` are refused ([the codes](https://github.com/varpulis/varpulis/blob/v0.12.0/crates/varpulis-engine/README.md#what-the-engine-refuses)).

The clock:

- `.within()`, windows and timers use the events' own time. 0.11.0 ran
  patterns on the clock of the machine; `VARPULIS_SASE_TIME=processing` still
  does.
- An event's time is its `@timestamp`, else `timestamp`, `ts`, `UtcTime` or
  `TimeCreated` ([the accepted forms](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#the-time-of-an-event)).
- For events that come late or out of order, write `.watermark(out_of_order:
  ...)` or `.allowed_lateness(...)`.
- A live host says when each event came, with `Program::feed_at` or
  `feed_json_at`, and may set an idle grace
  ([a live host](https://github.com/varpulis/varpulis/blob/v0.12.0/crates/varpulis-engine/README.md#a-live-host)).

Snapshots that 0.11.0 wrote are restored, in JSON, and in MessagePack with the
`binary-codec` feature of `varpulis-runtime`
([how their partial matches go on](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#conditions-without-a-value)).
The program must still load. An earlier version can refuse a snapshot that 0.12
writes.

### New

- **`varpulis-engine`**: compile a program, feed it events, take what comes
  out. No async runtime, no socket
  ([README](https://github.com/varpulis/varpulis/blob/v0.12.0/crates/varpulis-engine/README.md)).
- **`and` and `or` between the steps** of a `pattern` declaration
  ([both and either](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/operators.md#both-and-either-and-or)), and
  steps read by name or by event type in their conditions.
- **Absences**: `A -> NOT B` within a time gives a result when B did not come
  ([absence](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/operators.md#absence-not-b)).
- **Joins** run in `Program`, in the command and in the browser build
  ([joins](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/reference/joins.md)).
- **Budgets**: each evaluation, and each input event, has a bound on its work
  and memory ([what it may spend](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#what-an-evaluation-may-spend)).
- **Counts of what is lost**: `Program::losses` says what the program let go
  of without an error.
- **Snapshots**: `Program::snapshot` and `restore` keep the state over a
  restart. A snapshot that does not fit the program is refused, with the
  reason.
- **The browser build** (`varpulis-engine-wasm`) reads events and gives results
  as a host does
  ([what changes for its users](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-the-browser-builds-class-reads-events-as-a-host-does)).
- **`timer()` sources**, on a clock that the host names.
- **Sigma rules** are converted to VPL by
  [pysigma-backend-varpulis](https://github.com/varpulis/pySigma-backend-varpulis)
  0.4.0.

### Results that change

Compare the output of your programs with that of 0.11.0 before you rely on it.

- **Patterns**: the steps of a match go forward in time, a closure counts its
  own events, and a condition after a pattern says which event the match takes ([patterns](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-results-that-change-in-patterns),
  [conditions after a pattern](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-a-condition-after-a-pattern-says-which-event-the-run-takes),
  [closures](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-a-closure-ends-at-the-step-after-it-and-counts-its-own-events)).
- **Order**: each stream reads what it is given in time order, so some results
  come at a later event
  ([time order](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-each-stream-reads-what-it-is-given-in-time-order)).
- **Windows**: they close on event time, and late events are counted
  ([windows](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-results-that-change-in-windows)).
- **Joins**: `check` and the engine read a join alike, and an outer join gives
  an unmatched event once, when nothing can match it any more
  ([joins](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-joins-are-read-as-the-engine-runs-them-or-refused),
  [outer joins](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-an-outer-join-gives-an-event-that-nothing-matched-once-alone-when-nothing-can-match-it-any-more)).
- **Expressions and numbers**: a value that cannot be computed is absent, not
  made up. A filter without a value drops the event, and an `.emit()` leaves
  the field out
  ([values](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-a-float-is-finite-and-no-value-is-made-up),
  [expressions](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-results-that-change-in-expressions)).
- **Durations and dates** leave the engine as numbers of milliseconds. What
  reads the output has to change
  ([durations](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-a-duration-and-a-date-are-read-and-given-out-in-milliseconds)).
- **Outputs**: a host gets one output for each `.to()` that takes an event
  ([outputs](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-a-host-gets-an-output-for-each-to-with-its-topic)).
- **The command**: `varpulis simulate` reads and reports as a host does
  ([simulate](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed-breaking-varpulis-simulate-reads-and-reports-as-a-host-does)).

### Speed and memory

Figures of the changes that made them, each on its own case:

- A sequence without `.partition_by()` and with eight runs waiting or more: an
  event costs 0.24 to 0.34 µs when it advances none, and 1.2 to 4.4 µs per run
  completed and reopened, up to 100,000 runs
  ([how](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed--an-event-looks-up-the-runs-it-can-advance-instead-of-visiting-them-all)).
- With `.partition_by()` and 1,000 runs in one partition, completing a run and
  opening another costs about 2 µs
  ([how](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed--with-partition_by-an-event-looks-up-the-runs-of-its-partition-it-can-advance)).
- An absence by key, 95,000 events with about 14,000 keys open: 0.45 s
  ([how](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md#changed--an-absence-over-many-open-keys-no-longer-costs-them-all-per-event)).
- A small event that waits for a stream takes about 1.1 KB
  ([what waits](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/reference/windows-aggregations.md#what-a-stream-reads-first)).

### Known limits

Know these before you rely on a rule.

- A pattern holds 10,000 open runs, for each key with `.partition_by()`, unless
  the host sets another number. Past it, matches may be missing, and
  `runs_dropped` counts
  ([counts](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#conditions-without-a-value)).
- Each step of a run takes the next event that fits it: A, B, B gives one match
  of `A -> B`. There is no skip-till-any-match
  ([the default](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/guides/sase-patterns.md#the-default-skip-till-next-match)).
- A closure (`all X`) lists 20 events per match, and one run gives at most
  10,000 matches
  ([the caps](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/operators.md#the-kleene-event-cap)).
- A join holds at most 1,000 events per key from each source. A source that
  runs further behind than the join's lag (one window unless `lag:` says
  otherwise) loses matches ([clocks and bounds](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/reference/joins.md#clocks-and-bounds)).
- At most 10,000 events wait for one stream. Without an idle grace, they wait
  until the clock of the quiet type moves
  ([what a stream reads first](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/reference/windows-aggregations.md#what-a-stream-reads-first)).
- For sources that lag, a sequence keeps about 100,000 events for a program and
  10,000 for a step. Past that the earliest go, and `late_runs_cut` counts
  ([counts](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#conditions-without-a-value)).
- A JSON event holds 1,024 fields, lists of 10,000 elements, strings of
  262,144 bytes and 32 levels. The rest is left out and counted
  ([limits](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/types.md#what-one-json-event-may-hold)).
- An evaluation may take 1,000,000 steps by default. One that needs more is
  cut and counted ([budget](https://github.com/varpulis/varpulis/blob/v0.12.0/docs/language/syntax.md#what-an-evaluation-may-spend)).
- One program runs on one thread. The engine opens no connection and stores
  nothing: the host keeps the snapshots
  ([what you do not get](https://github.com/varpulis/varpulis/blob/v0.12.0/crates/varpulis-engine/README.md#what-you-do-not-get)).

### Every change

[changes/0.12.0.md](https://github.com/varpulis/varpulis/blob/v0.12.0/changes/0.12.0.md) lists every change since 0.11.0, in full. It was
written as the work went: some entries are about parts that were later removed.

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
