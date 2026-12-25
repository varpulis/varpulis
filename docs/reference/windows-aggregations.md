# Windows & Aggregations Reference

Complete reference for window types and aggregation functions in VPL.

## When windows close

Time windows are judged in the time the events carry. A program keeps a
clock per input event type, the latest timestamp read of that type. It
starts at the type's first input event with a usable time (see
[The time of an event](../language/syntax.md#the-time-of-an-event)), even
one that `.allowed_lateness()` drops: a type that comes behind the others
from its first event holds back the windows it feeds, as it would without
the lateness. A stream's clock is the slowest clock of the types feeding
it, through any chain of streams, less its `.watermark(out_of_order: ...)`.
A join is the exception: it reads a source with no operator, such as
`stream O = Order.watermark(out_of_order: 10s)`, by its event type, through
others with none too, so that the `.watermark()` and `.allowed_lateness()` of
such a stream would not reach the join: they are refused when the program loads
(E024), and written on the join they apply. A `.watermark()` on a source with
an operator holds the windows below the join too. How far behind an event can
come and still match is written on the join
([How Long a Join Waits](joins.md#how-long-a-join-waits)).
A stream reads another by the type its results carry: the stream's name,
the type of its `.emit as`, or a type a function emits in its `.process()`
([What a `.process()` gives](../language/syntax.md#what-a-process-gives)).
The types feeding the stream it reads feed it too. A type that streams
make has a clock of its own only when events of that type also come from
outside: a stream that reads it then waits for that clock as well.
A window holds
its events in time order, whatever order they come in, and closes once its
stream's clock reaches its end, whichever stream or partition moved the
clocks. An event does not close a window by arriving: it moves its type's
clock. A brute force counted per address on Security events raises its
alert on the next Security event of any kind stamped past the window's
end, not when the same address fails again, which after a successful logon
may never happen.

- A window fed by several types waits for the slowest of them, so a source
  that delivers late does not see its windows closed by a faster one. A type
  that never arrived does not hold anything back, and a quiet type only holds
  back the windows it feeds.
- What ended before an event comes before it, in every program: the event
  moves its type's clock, every window and absence the clocks have passed
  closes, every outer join gives the events alone that they have passed, then
  the streams read the event. So over `Load =
  Login.window(10s).aggregate(n: count())`, `Load as l -> Login as x` pairs
  each count with the login that ended its window. With an idle grace, what
  a quiet type held back comes before the event that arrives once the grace has
  run out, when the host gives the arrivals of its events, and after it when it
  gives none: the clock of the machine moves that type then, not the event. A
  stream that reads both reads them in time order all the same.
- Each stream reads what it is given in time order
  ([What a stream reads first](#what-a-stream-reads-first)): an event waits
  while a window, an absence or an outer join above the stream can still give
  it something dated before that event.
- Events come one at a time, as `varpulis simulate` and a Vejas detect unit
  feed them, or in batches: a batch gives what its events give one at a
  time, the same results at the same times and in the same order. The timers
  due together, in one call to `fire_due` or before one event on event time,
  run as one batch: a window that one of them closes gives its result before
  the next one runs. So the clock an event moves judges the events after it
  in its batch, and one stamped before it can come too late (below).
  `.watermark(out_of_order: 30s)` holds the windows 30 seconds longer for
  such events.
- The result of an `.aggregate()` over a time window carries the window's
  last instant, the latest time an event of it can carry: for a window
  from 9:00 to 9:05, 9:04:59.999999999, and for a session, its last event
  plus the gap. It carries that time whatever events reach the
  `.aggregate()`, through any filter between the two, held to the latest
  time a date holds. A count window's result carries the time of its last
  event, the one that filled it, through any filter as well; a window
  whose events a filter all drops gives none.
- One pass closes what the clocks have passed in every stream: before an
  event is read, and at an idle tick. Another follows an event that makes
  something due itself: a wait that it starts behind the clocks, or a window
  that a wait it cancels held back. When a pass closes the windows and
  absences of several streams, it takes them in time order, the earliest last
  instant first; an absence takes its place at its deadline, and an event that
  an outer join gives alone at its time plus the window. At one instant, a
  stream comes after those it reads, then in the order the program declares
  them, whatever their names, as when several streams read one event or
  several `timer()`s are due. What each close gives reaches the streams
  below, and the output, before the next close. So one pass gives the
  results of `.aggregate()`s, the matches of absences and the events that outer
  joins give alone in time order, but for two things that come after their time.
  A window that a `.watermark()` keeps behind an absence above it closes right
  after the match or the cancellation that lets it, unless events can wait in
  its stream, or in one linked to it by what one gives and the other reads: it
  then closes in its place in time
  ([What a stream reads first](#what-a-stream-reads-first)).
  A window whose events go on gives them at their
  own times when it closes (below), and what they start or feed comes then.
  A join, a sequence or an absence below two windowed streams reads what they
  give in time order all the same, in one pass or in several (above). A
  result behind the clock its type has reached is late, and the lateness
  rules apply to it as to an input event: for an absence, see
  [Absence](../language/operators.md#absence-not-b). The end of the input
  takes no pass: it takes the streams one after another (below).
- What a window emits reaches the streams below it before their own windows
  close, so a count over a count, or a correlation over a count, sees it in
  the right window. A stream holds the streams below it back to the
  earliest time of anything it may still give:
  - A time window that feeds an `.aggregate()` gives each result at its
    window's last instant, which the clock that closes the window has just
    passed, and no window opens whose last instant the clock has passed. A
    stream below it waits for nothing more than its `.watermark()`. Over a
    count per hour, a count per 5 minutes takes each hourly count at its
    hour's last instant, and gives its result as soon as the clock passes
    the 5 minutes that follow: in the same pass as the hour, when one event
    moves the clock that far.
  - A tumbling or sliding window whose events go on, with no `.aggregate()`
    after it, gives each event at its own time, up to the window's length
    before the clock that closes it. A stream below it keeps its own clock
    that much further behind, and behind the `.watermark()` of the stream
    above.
  - A session window whose events go on gives each event at its own time
    when its session closes. Events out of order that join a session can
    take it back as far as where the session before it closed, so nothing
    bounds how far before the clock they lie. A stream that closes on the
    clock, a time window, a pattern that time completes or an outer join,
    cannot read one through any chain of streams: the program is refused when
    it loads (E017). With an `.aggregate()` after the session window, each
    session gives one result, at its last instant. An inner join, a count
    window or a stream that only emits may read a session window whose events
    go on.
    The chain runs through them, so a time window below a join that reads
    one is refused. The check reads the program alone: a pattern that time
    completes is refused under `VARPULIS_SASE_TIME=processing` too, where
    its deadlines follow the wall clock.
  - A count window whose events go on, sliding or not, by key or not, gives
    each event it holds at its own time when it gives a result, and a
    window that does not fill, or a key that gets no more events, holds its
    events for as long as the input goes on: nothing bounds how far before
    the clock they lie either. A stream that closes on the clock cannot read
    one through any chain of streams, as for a session window (E017). With
    an `.aggregate()` after the count window, each result is one event, at
    the time of the event that filled the window. In place of a stream that
    closes on the clock, an inner join, a pattern that time does not complete,
    a count window or a stream that only emits may read a count window whose
    events go on, and takes its events in the order they arrive. The chain
    runs through them, so a stream that closes on the clock below one of
    them is refused too. A count window of one event gives each event on as
    it comes and holds none: any stream may read it.
  - A join dates each match at the latest event of its pair, so a window
    below a join waits for the clocks of the join's sources and no longer:
    the join's `.window()` is how far apart the events of a match can be,
    and holds no match back. An outer join also gives an event alone, at its
    time plus the window. A window below one stays open while such an event can
    still come dated in it, and for the join's `.allowed_lateness()` too
    ([When an Event Comes Out Alone](joins.md#when-an-event-comes-out-alone)).
- A sequence takes what waits for it, results and events, in time order
  ([What a stream reads first](#what-a-stream-reads-first)), and its steps
  go forward in time. Over
  `W1 = A.window(1h)` and `W2 = W1.window(5m)`, each result of W1 carries
  the last instant of its hour and opens a window of W2, which comes out
  once the clock is 5 minutes past that instant: in a pass that closes
  several hours of W1, after the result of its hour and before the next.
  So `W1 as x -> W2 as y` pairs a result of W1 with the result of W2 that
  counted it, and `W2 as y -> W1 as x` pairs a result of W2 with a result
  of W1 of a later hour. A batch gives the same pairs as its events fed
  one by one. Nothing is dropped as late; a result a run does not see,
  dated before the latest event the run holds, counts in
  `sequence_steps_out_of_order`.
- `.watermark(out_of_order: 30s)` on a stream holds its windows 30 seconds
  longer, for events that arrive late.
- A window in the stream of a pattern reads the pattern's matches as a
  window in a stream below it does: a time window waits for the matches the
  pattern holds back, such as the absences of a type that has not been read
  yet.
- At the end of a bounded input (`varpulis simulate`), every time window
  closes, and an outer join gives every event it still holds in no pair, dated
  at its time plus the window. A count window that has not filled gives nothing.
  Every absence, and every closure that ends its pattern under `.longest()`
  or `.subsets()`, completes as well where the latest time read of the types
  feeding the pattern, or of the events and results the pattern reads, has
  passed its deadline: the results of the windows the end of the input
  closes included, whatever `.watermark()` sits above or below the pattern.
  A wait whose deadline is later stays open, and holds nothing back. The end
  takes the streams one after another, upstream first, so each stream reads
  its inputs in time order: it reads a result only once every stream it
  reads, directly or through others, has given everything it will give
  before that result's time. So a wait completes before its stream reads the
  result that passes its deadline, and the streams below a pattern read its
  matches before any result dated after them, whatever path that result
  takes. What the end gives comes out in time order too. At one instant, the
  streams read it, and the output takes it, in the order the clock gives it:
  one close after another, the one due first before the others, those due
  together in the order a pass takes them, and what each gives breadth first
  through the streams below. Only below a time window whose events go on can
  two closes of one instant come the other way round: the clock gives what
  the first one lets go before the second closes. What a stream does through
  `.process()` with what it reads at the end happens as it reads, stream by
  stream. Over input in time order, a program gives as its events come what
  it would give if it had them all before it gave anything, but below a
  session window without an `.aggregate()`, whose events are read as they
  come.
- An event that comes too late is dropped and counted in `late_events`: one
  stamped before the end of a window that has given its result (for a
  session window, within the gap of a session that has given its result),
  or one that would open a window its stream's clock has already passed. A
  count window takes every event.
- A partitioned window forgets a key once its windows have all given their
  result. A tumbling or sliding window forgets it once the clock alone
  drops the key's late events; a session window, once the clock is more
  than three gaps past the last event of the key's last session.
- A key's session window, opened by the key's first event or by its first
  event after the key was forgotten, takes no event stamped more than two
  gaps before the clock that the events before that one had reached: such
  an event is late. Only a chain of events out of order reaches that far
  and joins a session: events of the key, each at most a gap before the
  earliest so far. One event cannot, since an event that opens a session
  is at most a gap behind the clock, and one that joins it at most a gap
  before that.
  Without `.partition_by()`, nothing is forgotten and there is no such
  bound.
- A stream with no `.emit()`, `.to()` or `.process()` sends nothing to the
  output when its windows close, at the end of the input too; the streams
  that read it get its results (W004).

A refused form, for reference: an hourly window over a session window
whose events go on (E017).

<!-- engine-refuses: E017 -->
```vpl
stream Visits = Click.partition_by(user).window(session: 30m)
stream PerHour = Visits.window(1h).aggregate(n: count()).emit(n: n)
```

With an `.aggregate()` after the session window, each session gives one
result, at its last event plus 30 minutes, and the hourly window counts it
in the hour that holds that instant:

```vpl
stream Sessions = Click.partition_by(user).window(session: 30m).aggregate(clicks: count())
stream SessionsPerHour = Sessions.window(1h).aggregate(sessions: count(), clicks: sum(clicks)).emit(sessions: sessions, clicks: clicks)
```

A live host can also let time pass when a source goes quiet: with an idle
grace set (`Program::set_idle_grace`; a Vejas detect unit sets
`VEJAS_IDLE_CLOSE_SECS`, 60 seconds by default), a type that has sent
nothing for the grace has its event time move on with the time that goes by,
less the grace. A brute force on a sparse source is then raised about a grace
after its window ends, and an event that waits for a quiet type is read about a
grace late. A live host needs a grace wherever a type can stay quiet.
`varpulis simulate` sets no grace: a replay is
judged in event time alone, and gives the same alerts however fast it runs.

The host says how much time goes by. It gives each event with its arrival
(`Program::feed_json_at`): when its bus stored the message, say. While nothing
comes, it calls `Program::tick_at` with the time on the same clock, once it has
fed all that came before. A type is silent from the arrival of its last event to
that of the event at hand, or to the tick, and what the silence has closed by
then comes out before the event is read. So the same events give the same
results whether they are read as they come or all at once after an outage, with
many ticks or with none, and by a program that was stopped: its snapshot keeps
the arrivals. Only the call that gives a result differs, and so its place among
those of other calls: what one call closes comes in time order. The
[time of an event](../language/syntax.md#the-time-of-an-event) is never later
than its arrival either, whatever clock stamped it.

A host that gives no arrival counts silence on the clock of the machine: from
when it feeds an event, and from the restore of a snapshot. It calls
`Program::tick()` while nothing comes. The clock of each type is kept in the
snapshot all the same.

A snapshot keeps every time window: its events, the windows it has given
and its stream's clock, each time to the nanosecond. It keeps the events that
wait to be read too, and a version of Varpulis that does not read those
refuses it.

It is put back in a program whose window reads the same source, by the same
key, with the same length and slide, or the same gap or number of events. A
program with another window refuses it while the window holds an event, and says
which it was and which it is. The source is the type behind the streams that
only filter: a condition above the window can change, and the events that it let
in before stay. A snapshot written by an earlier version does not say which
window it was: the restore goes by the key and the number of events alone.

In event time, a program restored from a snapshot gives what the program that
never stopped gives: the same results, in the same order, and the same counts,
whether it was just compiled or went on past the snapshot. This holds for the
snapshots this version writes. One written by an earlier version
keeps the end of the windows given, the clock and a sliding window's next
start to the millisecond. One older still keeps its events' times to the
millisecond too, and neither the end of the windows given nor the clock.
After a restore from either, a window can take an event that the program
that never stopped refused as late, or the other way round. It can close
at another event and hold other events, and so can the windows that open
after it. It can give again a result it gave before the snapshot, dated
to the millisecond, and results can come in another order.

An absence (`-> NOT B within 4h`, see
[Absence](../language/operators.md#absence-not-b)) completes on the same
clocks, and waits for the one of the type that can cancel it, B: a B that
comes late, but stamped inside the four hours, still cancels the run,
however far the other types' clocks have gone. A closure that ends its
pattern under `.longest()` or `.subsets()` waits likewise for the clock of
its own type, whose late events still extend it, and so does an absence that
follows a closure (`-> all C -> NOT B`), for C as for B. Under `.strict()`, a
closure that ends its pattern waits for the clocks of all the types the
pattern reads: an event of any of them can end it sooner. Each waits for the
type of each `.not()` clause too. When a stream makes that type, they wait
for the slowest clock of the input types feeding it, held back as the clock
of a window below it is: by the `.watermark()` of each stream on the way,
and by the length of a window whose events go on. A type not read yet holds
them too, since its first event may still come stamped before a deadline. A
type's clock is the latest time read of it across all keys. A run that an
event behind that clock starts waits as much longer as the event came late
([Absence](../language/operators.md#absence-not-b)). The lag of an event is
counted from the latest event of its type that has been read, so it shows short
by the time since the others' latest one: a key whose events all lag alike loses
little where theirs come often. Where they come less often than it is behind, or
where a key's events lag each by another time, `.watermark(out_of_order: 30s)`
holds each deadline 30 seconds longer, whatever the rate. The idle grace
releases a quiet type live, and a type not read yet from the first event the
program read. The end of the input releases the quiet types, and those not read
yet, to the latest time read of the types feeding the pattern, or of the events
and results the pattern reads, those the end of the input gives included. No
`.watermark()` holds that back, since nothing comes after the end of the input.
An absence or a closure whose deadline that time has passed completes, and one
whose deadline is later does not. Each is dated at its deadline, so a stream
below the pattern keeps its clock behind the earliest deadline of the runs still
open: at the end of the input, a window below takes the match a later result
completes before it closes.

### What a stream reads first

A count over a window is dated at the last instant of the window, and comes
once the clock has passed it. By then, later events of other types may have
come. A stream that reads both reads them in time order:

```vpl
stream Burst = Failed
    .partition_by(user)
    .window(1m)
    .aggregate(user: last(user), n: count())
    .having(n >= 3)
    .emit(user: user, n: n)

stream Breach = Burst as b
    -> Success where user == b.user as s
    .within(10m)
    .emit(user: b.user, failed: b.n)
```

A user fails to log in three times from 9:00:01 on, and succeeds at 9:01:04.
The minute ends at 9:01:01, and the next failed login, of any user, at 9:01:30,
closes it. `Breach` then reads the count, and the success after it, which has
waited since 9:01:04: the alert comes at 9:01:30, dated 9:01:04.

An input event is read as it comes. In a stream that waits for a result of
another, what waits is read in time order, the input events too, whatever order
they came in.

- An event waits while a window, an absence or an outer join above its stream,
  directly or through any chain of streams, can still give something dated before
  it. A window that holds an event can from its last instant on, or from its
  start when its events go on. An absence that ends its pattern can from its
  deadline on, once a run has come to it, and so can a closure that ends its
  pattern under `.longest()` or `.subsets()`, once it has taken an event. An
  outer join that holds an event of a side it keeps, in no pair, can from that
  event's time plus the window on. An inner join, a count window and a run that
  waits for a step give something only when an event comes: nothing waits for
  them.
- A pattern that ends on an absence gives each match at its deadline. So what a
  stream above it can still give, and what already waits for it, holds the
  streams below it from a `within` later on where it can start a run, from its
  own time on where a later step can take it, and not at all where it can only
  cancel a run. An input event still to come holds nothing.
- A sequence, an absence, a join and a window wait, since the order can change
  what they give. A stream that only filters or emits reads each event as it
  comes, and the streams below it wait in their turn. Where nothing can come out
  of order, as in a count over a count, nothing waits. Nor does an event wait
  for what no stream above can give: a rule gives the same results at the same
  calls whatever other rules stand beside it, those that read the same input
  events included.
- An absence is complete once what can cancel it has come past its deadline: it
  does not wait for what can only start another. An event that can cancel it,
  dated before its deadline, may itself wait for that, and is read first.
- This puts in order what has come in, and does not wait for what has not. An
  input event that comes behind others that wait is read before them. One that
  comes behind what the stream has read is read as it comes. So are the events of
  a session window without an `.aggregate()`, since nothing bounds how far back
  they lie. A sequence whose steps each take one event then finds the steps that
  it read before, and what an absence at its end forbids ([Timeout
  Handling](../guides/sase-patterns.md#timeout-handling)).
- Where events also come from outside under the name of a stream, declare that
  name with an `event`: they are then put in time order among what the stream
  gives. Without it, a stream that has nothing else to wait for reads them as
  they come.
- What waits is read once the clocks that close the window or the absence, or
  that let the outer join give its event, have passed it: here, at the next
  failed login. Where a type can stay quiet, a live
  host sets an idle grace, and what waits for that type is read about a grace
  late; without one, it waits until the clock of that type moves.
- At most 10,000 events wait for one stream, unless the host sets another number
  (`Program::set_max_waiting`). Past it, the stream reads all it has, then each
  event as it comes, until the clock of the type that lags behind moves, or the
  outer join above has let go of the event it held first. Each event it reads so
  before what was due before it counts in `events_read_early`, as does each that
  an outer join gives alone while a stream above it can still give one that
  matches it, and a line in the log names the stream and what it waited for. A
  sequence whose steps each take one event finds again those that it read so.
- The event that ends a wait has all that waited read in its call, and so has the
  one past the maximum: up to 10,000 events for each stream, each under the
  budget of its own input event. Most rules read them in a fraction of a second.
  A closure under `.longest()` that takes 9,900 of them reads them in about 5
  seconds. A host whose calls must stay short sets a lower maximum, or an idle
  grace. A small event that waits takes about 1.1 KB of memory: 11 MB for a stream
  where 10,000 wait.
- `Program::waiting` says how many events wait for each stream, since what time
  and for which type: none below an outer join, where any later event can end the
  wait. After a restore, it gives the type again from the next event or tick on.

## Window Types

### Tumbling Windows

Non-overlapping, fixed-duration windows. When the duration has passed in event time, the window emits and resets.

**Syntax:**
```vpl
stream Name = EventType
    .window(<duration>)
    .aggregate(...)
```

**Parameters:**
- `<duration>`: Window length (e.g., `5s`, `1m`, `1h`)

**Behavior:**
- A window opens at the time of its earliest event and lasts `<duration>`
  of event time: `[start, start + duration)`
- It closes once its stream's clock reaches its end, moved by any event of
  the types feeding it, not only one of its own (see
  [When windows close](#when-windows-close))
- The first event at or after its end opens the next window, so a quiet
  stretch gives no empty windows

**Example:**
```vpl
stream MinuteStats = SensorReading
    .window(1m)
    .aggregate(
        avg_value: avg(value),
        max_value: max(value),
        min_value: min(value),
        count: count()
    )
    .emit(
        avg_value: avg_value,
        max_value: max_value,
        min_value: min_value,
        count: count
    )
```

**Implementation:** `TumblingWindow` in `varpulis-runtime/src/window.rs`

---

### Sliding Windows

Overlapping windows that slide at a specified interval, providing a rolling view of data.

**Syntax:**
```vpl
stream Name = EventType
    .window(<size>, sliding: <slide>)
    .aggregate(...)
```

**Parameters:**
- `<size>`: Window size (e.g., `5m`)
- `<slide>`: Slide interval (e.g., `1m`), at most `<size>`: a longer slide
  would leave the events between two windows out of every one, and is
  refused when the program loads (E013). So is one so short that an event
  is in more than 100,000 windows (`.window(1h, sliding: 1ms)`)

**Behavior:**
- The first window opens at the time of the earliest event and lasts
  `<size>`; the next opens `<slide>` later, and so on while the events go
  on. Each window closes once its stream's clock reaches its end, and gives
  its result when it holds an event: an event counts in every window of
  the series that covers it
- An event stamped after the end of every window given so far starts a new
  series at its time
- `.window(5s, sliding: 2s)` over events at 0, 2.5, 3, 3.5 and 4 seconds
  gives 5 for `[0s, 5s)`, 4 for `[2s, 7s)` and 1 for `[4s, 9s)`

**Example:**
```vpl
stream RollingAverage = TemperatureReading
    .window(5m, sliding: 30s)
    .aggregate(
        rolling_avg: avg(temperature),
        recent_max: max(temperature)
    )
    .emit(rolling_avg: rolling_avg, recent_max: recent_max)
```

**Implementation:** `SlidingWindow` in `varpulis-runtime/src/window.rs`

---

### Count Windows

Windows based on event count rather than time.

**Syntax:**
```vpl
stream Name = EventType
    .window(<n>)
    .aggregate(...)
```

**Parameters:**
- `<n>`: Number of events per window

**Behavior:**
- Collects exactly N events
- Emits when count is reached. A window that has not filled when the input
  ends gives nothing: with `.window(100)`, the last 40 of 240 events are in
  no result
- Resets to empty after emission
- Takes its events one at a time, those that come to it at once too, such as
  the matches one event completes: each result is of the N events of one
  window
- With no `.aggregate()` after it, the window passes each event it holds on
  at its own time when it fills, and a window that does not fill holds its
  events for as long as the input goes on. A stream that closes on the
  clock, a time window, a pattern that time completes or an outer join,
  cannot read it through any chain of streams: the program is refused when it
  loads (E017), the message naming the reader and the count window. Put an
  `.aggregate()` after the count window, where its stream has none before
  it, or, in place of the stream that closes on the clock, read the count
  window itself with an inner join, a pattern that time does not complete, a
  count window or a stream that only emits: the check follows the chain
  through those too. A window of one event, `.window(1)`, gives each event
  on as it comes and holds none: any stream reads it.

**Example:**
```vpl
stream BatchProcessor = Transaction
    .window(100)
    .aggregate(
        batch_total: sum(amount),
        batch_count: count()
    )
    .emit(batch_total: batch_total, batch_count: batch_count)
```

A refused form, for reference: a minute window over a count window whose
events go on (E017).

<!-- engine-refuses: E017 -->
```vpl
stream Batches = Transaction.window(3)
stream PerMinute = Batches.window(1m).aggregate(n: count()).emit(n: n)
```

With an `.aggregate()` after the count window, each batch of three gives
one result, at the time of the transaction that filled it, and the minute
window counts it in the minute that holds that instant:

```vpl
stream BatchTotals = Transaction.window(3).aggregate(total: sum(amount))
stream TotalsPerMinute = BatchTotals.window(1m).aggregate(batches: count(), total: sum(total)).emit(batches: batches, total: total)
```

**Implementation:** `CountWindow` in `varpulis-runtime/src/window.rs`

---

### Sliding Count Windows

Count-based windows with overlap.

**Syntax:**
```vpl
stream Name = EventType
    .window(<size>, sliding: <slide>)
    .aggregate(...)
```

**Parameters:**
- `<size>`: Window size in events
- `<slide>`: Slide size in events, at most `<size>` (E013)

**Behavior:**
- Gives its first result when it has filled, then one every `<slide>` events.
  The events after the last result are in none when the input ends.
- Takes its events one at a time, as a count window does: each result is of
  the events of one window.
- With no `.aggregate()` after it, each result passes on every event the
  window holds, at its own time, as a count window does, and a stream that
  closes on the clock cannot read it through any chain of streams (E017),
  unless the window holds one event. Put an `.aggregate()` after the
  sliding count window, where its stream has none before it, or, in place
  of the stream that closes on the clock, read the window itself with an
  inner join, a pattern that time does not complete, a count window or a
  stream that only emits.

**Example:**
```vpl
stream RollingBatch = Reading
    .window(100, sliding: 25)
    .aggregate(
        rolling_sum: sum(value)
    )
    .emit(rolling_sum: rolling_sum)
```

**Implementation:** `SlidingCountWindow` in `varpulis-runtime/src/window.rs`

---

### Session Windows

Windows of activity: events no more than a gap apart in time are one
session.

**Syntax:**
```vpl
stream Name = EventType
    .partition_by(<field>)
    .window(session: <gap>)
    .aggregate(...)
```

**Behavior:**
- Events no more than `<gap>` apart in time are one session, whatever
  order they come in; an event that falls within the gap of two sessions
  joins them
- A session closes once its stream's clock is more than `<gap>` past its
  last event, and the result of an `.aggregate()` over it carries its last
  event plus the gap
- A stream that closes on the clock reads a session window through an
  `.aggregate()` only ([When windows close](#when-windows-close), E017)

**Implementation:** `SessionWindow` in `varpulis-runtime/src/window.rs`

---

### Partitioned Windows

Any window type can be partitioned by a key field.

**Syntax:**
```vpl
stream Name = EventType
    .partition_by(<field>)
    .window(<params>)
    .aggregate(...)
```

In a pattern, the key may be written with the step alias that binds it —
`.partition_by(login.user_id)` — which means the same thing as
`.partition_by(user_id)`: partition keys are resolved per incoming event, before
any alias is bound, so the alias is documentation for the reader. The alias must
name a step of that pattern. The matches carry the key, and a `.window()` or an
`.aggregate()` over them in the same stream is by that key, that of a named
pattern's `partition by` included.

`event_type` and `timestamp` are keys as a field is, and every event has them:
`.partition_by(event_type)` has a window for each type a `merge()` gives, and
`.partition_by(timestamp)` puts together the events of one millisecond.

Two events share a partition, of a pattern or of a window, when their keys
are equal as [`==` compares them](../language/operators.md#what-is-equal-is-one-value):
`7` and `"7"` are two keys, as are `true` and `"true"`, and `7` and `7.0` are
one, as are `[7]` and `[7.0]`, and all the NaNs.

An event that does not carry the key joins no partition, and counts in
`filters_without_value`, as a condition on a field the event does not carry
has no value. A window does not take it. In a pattern, no run takes it and it
opens none, and a `.not()` event without it cancels nothing. So every step's
event must carry the key: in `A as a -> B where uid == a.user as b
.partition_by(a.user)`, a `B` without `user` is never taken. `varpulis check`
warns about a step whose event is declared without the key (W035); correlate
such a step in its `where` instead. An event whose key is `null` does carry
one: `null` is a key of its own.

A computed key (`.partition_by(a + b)`, `.partition_by(lower(host))`) is
**refused at compile time**. It used to be dropped on the floor, leaving a global
window and an unpartitioned pattern engine. Derive the value into a field with
`.select()` or `.emit()` first, then partition on that field.

**Behavior:**
- Each key has its own windows, opened by its own events; the stream's
  clock closes them all, the earliest end first, and keys in order when
  two windows end together: `null`, bools, numbers by value, strings, then
  the other kinds. A list or a map of more than 256 elements comes after the
  shorter ones, and among its like in an order that is the same at each run
- Each result of `.aggregate()` carries the last instant of its window,
  so the results leave in time order: the earliest last instant first,
  and by key when two windows end together. A join of them judges each at
  the time it carries ([Window Results](joins.md#window-results))
- Each result of `.aggregate()` carries its key under the key field's
  name, so `.emit(device: device_id)` reads it, and under `_partition`:
  under `_partition` alone when the key is `timestamp`, which reads the
  time of the result. `7` and `7.0` are one key, which comes out as the
  first event of the window holds it, and in a match as its first event
  does. An aggregate of the key field's name takes the key's place, as
  `k: last(k)`, which gives it as the last one does
- A key whose windows hold nothing is dropped once the clock has gone a
  window's length past the last one it gave, so memory scales with the
  keys of the open windows
- A count window holds a key while it holds an event of it. That of
  `.window(3)` is dropped with the third event, and starts again with the next
  one; that of `.window(3, sliding: 1)` always holds its last three. The clock
  closes none, so a key that comes once keeps its one event

**Example:**
```vpl
stream PerDeviceStats = SensorReading
    .partition_by(device_id)
    .window(1m)
    .aggregate(
        device: last(device_id),
        avg_reading: avg(value),
        readings: count()
    )
    .emit(device: device, avg_reading: avg_reading, readings: readings)
```

**Implementations:**
- `PartitionedTumblingWindow` in `window.rs`
- `PartitionedSlidingWindow` in `window.rs`
- `PartitionedSessionWindow` in `window.rs`

---

## Duration Units

| Unit | Abbreviation | Example |
|------|--------------|---------|
| Milliseconds | `ms` | `500ms` |
| Seconds | `s` | `30s` |
| Minutes | `m` | `5m` |
| Hours | `h` | `1h` |
| Days | `d` | `1d` |

**Examples:**
```vpl
.window(500ms)  # Half second
.window(30s)  # 30 seconds
.window(5m, sliding: 1m)  # 5 min window, 1 min slide
.window(1h)  # 1 hour
.window(1d)  # 1 day
```

---

## Aggregation Functions

All aggregations operate on events within a window: a stream has a
`.window()` before its `.aggregate()`, and is refused without one (E093).

`sum`, `avg`, `min`, `max`, `stddev`, `ema` and the percentiles read the
numbers of their field. An event without the field, or with it `null`, is
passed over, as `count(x)` passes it over. An event where the field holds
something other than a number (a string, a bool, NaN) is skipped, and
counted in `values_left_out`, once by each aggregate that skips it. Each
gives `null` when no event of the window holds a number, `stddev` with
fewer than two. `sum` gave 0.0 there, so `.where(s < 1)` held for a window
with nothing to sum; the strings were skipped without a word, and a NaN
made `stddev` and `ema` NaN.

An aggregate is computed in an `.aggregate()`, under a name that the
operators after it read. Written elsewhere it has nothing to compute from,
and the program is refused when it loads (E053): `.having(count() > 2)`,
`.where(stddev(value) > 1)`, `.emit(n: count_distinct(user))`. Write
`.aggregate(n: count()).having(n > 2)`. `count`, `sum`, `avg`, `min`, `max`,
`first` and `last` also read a list that an event carries, `sum(readings)`,
and every aggregate the events a step took, after a sequence: `count(b)`,
`stddev(b.value)`
([builtins](../language/builtins.md#aggregates-outside-an-aggregate)).

The argument is an expression, computed on each event: `sum(price * qty)`.
An aggregate inside it takes a list the event carries;
`max(value - avg(value))` is refused (E053), and `max(value) - avg(value)`
is the difference.

### `count()` and `count(x)`

`count()` counts the events in the window. `count(x)` counts the events in
which `x` has a value, as SQL's `COUNT(x)`: an event without the field `x`,
or with `x` null, is not counted.

**Signature:** `count() -> int`, `count(field | expression) -> int`

**Example:**
```vpl
.aggregate(total_events: count(), with_reading: count(value))
```

The argument may be an expression, which is counted where it has a value:
`count(x > 3)` counts the events that carry `x`, whether `x > 3` holds or
not. To count the events in which it holds, filter first:
`.where(x > 3)` before the window, then `count()`.

---

### `sum(field)`

Sum numeric field values.

**Signature:** `sum(field | expression) -> float | null`

**Returns:** `null` if no event of the window holds a number in the field.

The argument may be a field name or an expression evaluated per event, so
`sum(price * quantity)` sums the products rather than requiring a precomputed
column. The same holds for `avg`, `min`, `max`, `stddev`, the percentiles, and
`count_distinct`. The expression may call the program's functions, declared
above or below the stream: with `fn sq(v: int) -> int`, `max(sq(x))` is the
greatest square. It was `null` on every window, the expression evaluated
with no function. An event where the expression has no value is skipped and
counted in `values_left_out`; one where its evaluation is cut (a call nested
too deep, its [budget](../language/syntax.md#what-an-evaluation-may-spend)
spent) is skipped and counted in `calls_cut`. Once what the closing of the
window may spend in all is spent, 128 000 000 steps by default and 5 000 for
each of its events (but for those of the event that fills it), no further event
is read: a field of the aggregate that would miss one has no value, and is left
out of the result and counted in `values_left_out`.

Aggregates combine with `+`, `-`, `*` and `/` and with numbers, as in
`(max(x) - min(x)) * 8` or `count() / count_distinct(k)`, computed as
[operators](../language/operators.md) says: two integers give an integer,
`/` truncating (`5 / 3` is 1; `count() * 1.0 / count_distinct(k)` is
1.67). A division by zero, an integer past 64 bits, a `null` side or a
side past the floats (`1.0 / sum(x)` over two readings of 1.0e308) has no
value: the field is left out of the result and counted in
`values_left_out`. A division by an integer zero was 0, and by a float
zero NaN. A division by a literal zero, `sum(x) / 0`, is refused when the
program loads (E062).

**Example:**
```vpl
.aggregate(
    total_amount: sum(amount),
    total_quantity: sum(quantity),
    notional: sum(price * quantity)
)
```

---

### `avg(field)`

Compute the arithmetic mean.

**Signature:** `avg(field: string) -> float | null`

**Returns:** `null` if no events contain the field.

**Example:**
```vpl
.aggregate(average_price: avg(price))
```

---

### `min(field)`

Find the minimum value.

**Signature:** `min(field: string) -> float | null`

**Example:**
```vpl
.aggregate(lowest_temp: min(temperature))
```

---

### `max(field)`

Find the maximum value.

**Signature:** `max(field: string) -> float | null`

**Example:**
```vpl
.aggregate(highest_temp: max(temperature))
```

---

### `stddev(field)`

Compute the sample standard deviation using Welford's online algorithm.

**Signature:** `stddev(field: string) -> float | null`

**Returns:** `null` if fewer than 2 values.

**Example:**
```vpl
.aggregate(temp_variance: stddev(temperature))
```

**Algorithm:** Single-pass Welford's algorithm for numerical stability.

---

### `percentile(field, q)`

Compute the q-th percentile using linear interpolation. The quantile `q` is specified as a float between 0.0 and 1.0.

`q` is read once, when the program loads: a number, a constant, or arithmetic on
them. Two integers divide as integers, so `percentile(latency, 95 / 100)`, whose
quantile would be 0, is refused (E081): write `95 / 100.0`.

**Signature:** `percentile(field: string, q: float) -> float | null`

**Example:**
```vpl
.aggregate(
    p50_latency: percentile(latency, 0.5),
    p95_latency: percentile(latency, 0.95),
    p99_latency: percentile(latency, 0.99),
    p999_latency: percentile(latency, 0.999)
)
```

**Algorithm:** Sort-based with linear interpolation. Collects all f64 values, sorts, then interpolates at the quantile position.

---

### `median(field)`

Shorthand for the 50th percentile.

**Signature:** `median(field: string) -> float | null`

**Example:**
```vpl
.aggregate(median_price: median(price))
```

---

### `p50(field)` / `p95(field)` / `p99(field)`

Convenience aliases for common percentiles.

**Signature:** `p50(field) -> float | null` (equivalent to `percentile(field, 0.5)`)

**Example:**
```vpl
.aggregate(
    p50_latency: p50(latency),
    p95_latency: p95(latency),
    p99_latency: p99(latency)
)
```

---

### `collect(field)`

Not an aggregate of `.aggregate()` yet: `check` refuses it (E070). After a
sequence, `collect(alias.field)` lists the values a closure took
([builtins](../language/builtins.md)).

---

### `first(field)`

Return the first value in the window (by event order).

**Signature:** `first(field: string) -> value | null`

**Example:**
```vpl
.aggregate(
    window_start: first(timestamp),
    initial_value: first(value)
)
```

---

### `last(field)`

Return the last value in the window (by event order).

**Signature:** `last(field: string) -> value | null`

**Example:**
```vpl
.aggregate(
    window_end: last(timestamp),
    final_value: last(value)
)
```

---

### `distinct(field)` / `count_distinct(field)`

Count unique values of a field: one for all those that
[`==` holds equal](../language/operators.md#what-is-equal-is-one-value), `7` and
`7.0` or `[7]` and `[7.0]`. An event without the field, or with it null, counts
for none, and a window with no value counts 0.

**Signature:** `count(distinct(field: string)) -> int`

**Example:**
```vpl
.aggregate(
    unique_users: count(distinct(user_id)),
    unique_products: count(distinct(product_id))
)
```

---

## What a Slide Costs

Each result of a sliding window is computed from every event the window
holds: no aggregate carries a running total from one slide to the next. So
each aggregate reads an event once for every window it is in, the size of the
window divided by its slide: 12 times with `.window(1h, sliding: 5m)`, 3,600
times with `.window(1h, sliding: 1s)`, 1,000 times with
`.window(1000, sliding: 1)`, and once in a tumbling window. Take the widest
slide that answers the question.

---

## SIMD Optimization

`sum`, `avg`, `min` and `max` each copy the numbers of their field into an
array of floats, then add or compare them there. On an x86_64 processor with
AVX2, detected when the program runs, that last pass (`sum_f64`, `min_f64`,
`max_f64` in the `varpulis-simd` crate) takes four numbers per instruction.
Elsewhere, the browser build included, it is a plain loop, unrolled by four
for the sum. It makes the additions of the sum in the same order, and both
put -0.0 below 0.0, so the four aggregates are the same on every machine, to
the last digit and to the sign of a zero. Reading the events is not
vectorised, and no other aggregate is.

### Fallback

On non-AVX2 systems, scalar 4-way loop unrolling provides ~2x speedup over naive loops.

---

## Memory Considerations

### Window Memory Usage

| Window Type | Memory Formula |
|-------------|----------------|
| Tumbling | `O(events_per_window)` |
| Sliding | `O(events_per_window)` |
| Count | `O(window_size)` |
| Partitioned | `O(partitions × events_per_window)` |

### Recommendations

1. **Use appropriate window sizes**: Smaller windows = less memory
2. **Partition carefully**: Each partition key creates a separate window
3. **Consider count windows**: Fixed memory usage vs. time windows
4. **Monitor partition growth**: Unbounded partition keys can exhaust memory

---

## Examples

### Real-time Monitoring

```vpl
stream SensorAlerts = SensorReading
    .partition_by(sensor_id)
    .window(1m)
    .aggregate(
        sensor: last(sensor_id),
        avg_value: avg(value),
        max_value: max(value),
        readings: count()
    )
    .where(avg_value > 80 or max_value > 95)
    .emit(sensor: sensor, avg_value: avg_value, max_value: max_value)
```

### Rolling Statistics

```vpl
stream RollingStats = MarketData
    .window(5m, sliding: 10s)
    .aggregate(
        vwap: sum(price * volume) / sum(volume),
        high: max(price),
        low: min(price),
        volatility: stddev(price)
    )
    .emit(vwap: vwap, high: high, low: low, volatility: volatility)
```

### Batch Processing

```vpl
stream BatchReport = Transaction
    .window(1000)
    .aggregate(
        batch_num: count(),
        total_value: sum(amount),
        avg_value: avg(amount),
        unique_customers: count(distinct(customer_id))
    )
    .print("Processed batch:", batch_num, "txns,", total_value, "total")
    .emit(
        batch_num: batch_num,
        total_value: total_value,
        avg_value: avg_value,
        unique_customers: unique_customers
    )
```

### Latency Percentiles

```vpl
stream ApiLatency = RequestEvent
    .partition_by(endpoint)
    .window(1m)
    .aggregate(
        endpoint: last(endpoint),
        median: median(latency_ms),
        p95: p95(latency_ms),
        p99: p99(latency_ms),
        p999: percentile(latency_ms, 0.999),
        count: count()
    )
    .where(p99 > 500)
    .emit(
        alert: "high_latency",
        endpoint: endpoint,
        p99_ms: p99,
        request_count: count
    )
```

### Multi-Level Aggregation

```vpl
# First level: per-device minute stats
stream DeviceMinutes = SensorReading
    .partition_by(device_id)
    .window(1m)
    .aggregate(
        device: last(device_id),
        minute_avg: avg(value)
    )
    .emit(device: device, minute_avg: minute_avg)

# Second level: all-device hour stats
stream HourlyOverview = DeviceMinutes
    .window(1h)
    .aggregate(
        active_devices: count(distinct(device)),
        overall_avg: avg(minute_avg),
        hottest_device: max(minute_avg)
    )
    .emit(
        active_devices: active_devices,
        overall_avg: overall_avg,
        hottest_device: hottest_device
    )
```

---

## See Also

- [Language Tutorial](../tutorials/language-tutorial.md) - Learn VPL basics
- [SASE+ Pattern Guide](../guides/sase-patterns.md) - Pattern matching over windows
