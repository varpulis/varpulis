# ADR-006: Emission Modes (Each / Longest / Subsets)

**Status:** Accepted
**Date:** 2026-04-08
**Authors:** Varpulis Team

## Context

The SASE+ paper (SIGMOD 2008, Agrawal/Diao/Gyllstrom/Immerman) defines event selection strategies (strict contiguity, partition contiguity, skip-till-next-match, skip-till-any-match), and the strategy decides how many matches there are. Under skip-till-any-match (STAM), a Kleene closure like `SEQ(A, B+, C)` has **2^N − 1** matches for one A and one C, one per non-empty subset of the Kleene events. The paper's verbose mode outputs each of them; its compressed mode gives them in one shared structure.

For practitioners using Varpulis, this exponential output is rarely what they want. A pattern like `Start -> all TempReading as r -> End` with 9 readings would emit 511 matches under STAM. Most users expect either:
- **One emit per reading** (linear, "for each B do something")
- **One emit at completion** with all readings accessible

A bug discovered in 2026-04-07 was that `complete_run()` short-circuited and returned only **1 match** for these patterns instead of either 511 (per spec) or 9/1 (per common sense). The bug was hidden by 18+ tests using `assert!(!results.is_empty())` instead of asserting exact counts.

This ADR documents the decision to **separate selection strategy from emission mode** as orthogonal concerns, choose practitioner-friendly defaults, and provide explicit operators for users who want spec-compliance or alternative semantics.

## Decision

### Two orthogonal axes

We split SASE+ output semantics into two independent operators:

1. **Selection strategy** (`SelectionStrategy` enum, `varpulis-sase/src/types.rs`):
   - `StrictContiguous` — events must be adjacent
   - `SkipTillNextMatch` — an event that a run takes opens no other run
   - `SkipTillAnyMatch` — overlapping runs from every anchor (default); the name is not the paper's, see the [amendment of 2026-12-27](#amendment-2026-12-27-what-the-strategies-are-in-the-papers)

2. **Emission mode** (`EmissionMode` enum, `varpulis-sase/src/types.rs` — new):
   - `Each` — emit one match per Kleene event extension (linear)
   - `Longest` — emit one consolidated match at terminator/break
   - `Subsets` — emit one match per non-empty subset of the Kleene capture

User-facing operators in VPL:
- `.strict()`, `.stnm()`, `.stam()` — selection
- `.each()`, `.longest()`, `.subsets()` — emission

### Default emission mode

The default is `EmissionMode::Each`. Rationale:

1. **Practitioner intuition**: Most CEP users coming from Esper or FlinkCEP expect "fire on each event" semantics. Asking them to configure a mode for the most common case is friction.
2. **Linear cost**: `Each` is O(N) in the Kleene size — predictable and bounded.
3. **No data loss**: Each captured Kleene event produces an observable output, so users can react to every step.

The default is **overridden to `Longest`** for monotonic patterns (`.increasing()` / `.decreasing()`) because users writing those operators want one "trend ended" alert, not one per data point. Users can flip back with `.increasing(temp).each()`.

### Subsets mode is opt-in

`.subsets()` is the only mode that produces exponential output. We keep it available because:
- It gives the matches that STAM has for the events of one closure
- The enumeration of the subsets was already implemented; not exposing it would waste existing infrastructure

It's capped at `MAX_ENUMERATION_RESULTS = 10_000` and documented prominently as "expert mode".

### Single-run-per-partition for Kleene-final-from-start

For patterns where the start state directly leads to a Kleene with `has_epsilon_to_accept` (e.g., bare `B+` or `all B as b`), only one active run per partition is allowed. Otherwise STAM would create a new run on each event AND extend the existing run, producing duplicate emissions for every Kleene step.

The run counts as active for the events its `within` covers, from its first event: an event past it opens the next run, even while the first stays open behind the clock for events that come late, and so does a late event stamped before the run's first.

This is detected via `Nfa::is_kleene_final_from_start()`. The check excludes patterns like `all B -> Tick` where the Kleene has a terminator transition (not just an epsilon to Accept), since for those, multiple anchored runs ARE meaningful.

### `complete_run` dispatch

```rust
fn complete_run(run, limits, evaluator, mode: EmissionMode) -> RunAdvanceResult {
    // Deferred predicate forces enumeration regardless of mode
    if has_deferred_predicate { return CompleteMulti(enumerate_with_filter(...)); }

    match mode {
        Each if has_kleene_capture => Drained,  // already emitted during accumulation
        Each => Complete(...),                    // non-Kleene pattern, emit normally
        Subsets if has_kleene_capture => CompleteMulti(enumerate_with_filter(...)),
        Subsets => Complete(...),                 // non-Kleene
        Longest => Complete(...),                 // single match with last captured
    }
}
```

The new `Drained` variant signals "run is finished, drop it, don't emit a final match" — used by Each mode when matches were already produced during Kleene accumulation and the terminator should not duplicate.

## Alternatives Considered

### Default to `Longest`

Closer to FlinkCEP's "first match" semantics. Rejected because users frequently want intermediate emissions during accumulation (e.g., for streaming dashboards), which one match at the end does not give.

### Default to `Subsets`

The matches of STAM for a closure. Rejected because exponential output is impractical for typical workloads — a 20-event Kleene produces over a million matches.

### Single mode flag instead of two axes

Combine selection and emission into one enum. Rejected because they're genuinely orthogonal: a user might want STNM selection (no overlapping runs) with Subsets emission (every subset of the closure of the single match).

### Auto-detect mode from pattern shape

Have the engine pick the mode based on whether the Kleene is followed by a terminator. Rejected as too magical — users can't predict the behavior without reading the engine source.

### Amendment (2026-09-23)

Two corrections, both found by running shipped detection rules.

- **`Each` emits when the pattern completes.** For a closure that ends the
  pattern (`A -> all B`) that is at every event the closure takes, as above.
  For a closure followed by another step (`A -> all B -> C`) the one match per
  closure event is now produced when C arrives, each match holding the closure
  as it stood at its event. It used to be produced at each B, before C and
  whether or not C ever came, and the run was then dropped at C: the
  brute-force rule (`failed -> all failed -> success`) alerted on failed
  logins alone and never on the success. "React to every step" is kept for
  closures that end a pattern; a step that has not happened is not a match.
- **`SkipTillNextMatch` does not start a run on an event a run took.** The
  non-overlapping behaviour this ADR describes had not been implemented: every
  event that could open the pattern opened a run under every strategy, so
  `.stnm()` changed nothing. Under `.stnm()` an event that extends a run now
  opens no other one; with `.longest()` a brute force of any length is one
  alert.

### Amendment (2026-12-20): one run per trend

A trend is a closure whose condition reads its own alias: `.increasing()`,
`.decreasing()`, `all B where x > b.x as b`. Under `.longest()`, a trend's
default, a run gives one match, so one alert per trend takes one run per
trend:

> A trend has one run per group: it starts at the last event before the
> trend's first point, and while the trend lasts an event that does not
> continue it opens no other run.

1. **Groups are written.** A trend's group is its partition
   (`.partition_by()`), its run of the steps before the anchor step (each
   run of them is a group of its own, as the selection opens them), and
   its keys: each field or field path that a part of the top-level `and`
   of the trend's condition compares with `==` to the same field or path
   of the closure's own alias, of the anchor or of an alias bound before
   it, either side. The key's value is the base's, or that alias's; the
   events without a value there, or with `null`, are one more group. A key
   inside a function, under `or` or `not`, between two different fields
   or paths, or reached through a place in a list (`tags[0]`) is a condition
   like any other. The engine reads the keys from the condition once, at load.
2. **Until the trend's first point, the base moves where the anchor step
   completes:** at the step, at either alternative of an `or`, at the
   second half of an `and`, or at the last step of a sequence inside them.
   A run holds the event the rise is measured from: the last event of the
   anchor step, or the trend's first event in a pattern that starts with
   the trend and has a step after it. An event that completes the anchor
   step for a run of the group, and that the trend does not take as its
   first point, becomes the base, whatever part of the condition refuses
   it; an event that only starts a part of the anchor step, or that the
   anchor's own condition refuses, moves no base. At the pattern's first
   step, the run that completes the anchor step takes the place of the
   group's waiting run, and when several do at one event, the one the
   selection opened last stays. Past it, when the anchor step is one step
   or an `or` of single steps, the waiting run takes the event in place,
   keeping its earlier steps and its `within`; the other alternative's
   alias no longer holds an event. An absence between the anchor and the
   trend is watched from the new anchor.
   *Amended (2026-12-31):* several absences there are, too. Past an absence
   before the anchor step, once an event that it forbids has come since the
   step before it, no event completes the anchor step for the run, and the
   base stays.
3. **While the trend lasts,** an event of its type and group that does not
   continue it ends a trend that ends the pattern, with its match; that
   event is not in the run, and opens the next run under `SkipTillNextMatch`
   as under `SkipTillAnyMatch`. In a trend followed by another step, an
   event of its group that the next step does not take is a dip: the trend
   skips it, and it opens no run in the group. A run of the group that
   completes the anchor step while the trend lasts leaves, with the events
   it holds.
4. **Events that say nothing about the trend** open no run in a group that
   has one, and neither move the base, continue, end nor dip the trend: an
   event of the trend's type that its condition does not take and that
   lacks a value the condition compares through the closure's own alias,
   or holds `null` there, and, on the events' time, an event stamped before the latest
   event of the group's run, which is hidden from it and counted, as any
   hidden event, when it could have taken a step. An event the condition
   takes is in the trend, whatever it lacks. In a group with no run, they
   are read as any event.
5. An event of another group goes to its group's run, or opens one.
6. **At most one run per group is past its anchor step,** waiting for the
   trend's first point or in the trend, and it stays until it completes,
   its `within` passes or the run cap drops it. Runs inside the anchor
   step and in the steps before it follow the selection and its bounds
   (`within`, the clock, the run cap), as in a pattern without a trend.
7. **A run past its `within` ends at its group's next event.** An event
   stamped past the `within` of its group's run, or one so stamped that
   completes the anchor step for a run of the group, ends that run as the
   clock passing its deadline would: a trend that ends the pattern gives
   its match, dated at the deadline; a run waiting for its trend, or a
   trend followed by a step, is dropped and counted as expired. The event
   then counts as if the group had no run. Under a watermark that lets
   events arrive late, an event that comes after, stamped inside the ended
   run's window, is hidden from the group's new run (point 4).
   *Amended (2026-12-24):* a trend that ends the pattern ends at such an
   event of its own type, or by the clock of that type. An event of another
   type leaves it open, past its `within`, for the readings that come late,
   and still counts as if the group had no run. A match that an event
   completes comes at once, and a forbidden event read after it cancels
   nothing. One that time completes waits for the clock of each type that can
   still cancel it or cut the trend short: that of a `.not()`, or under
   `.strict()` any the pattern reads. A trend that an absence follows waits
   for time, and for the clock of the type the absence forbids.

Past the pattern's first step, an anchor step that is an `and`, or that
holds a sequence, keeps the event that completed it first as the base. To
move it, the waiting run would have to go back inside the anchor step, as
copies of itself that each wait for a part of the step, and a snapshot
would have to keep them. In `A as a -> (B as p or (C as q -> D as r)) ->
all T.increasing(v) as t`, over an A, a B at 10, a C, a D at 5, then T
readings 7 and 0, the B stays the base and there is no match. In
`A as a -> (B as p and C as s) -> all T.increasing(v) as t`, over an A, a
B at 10, a C at 1, a B at 4, a C at 5, then T readings 6 and 0, the first
B and C stay, and the match holds them and the 6. The single run per
partition above stays for a closure that starts and ends the pattern
without a trend.

Every entry into the engine (`process`, `process_with_result`,
`process_instrumented`) opens runs through one function that applies this
rule, from what each run holds and what its own step read: a run reads the
trend's condition once for an event. Past the pattern's first step, the
anchor's step reads an event the trend refused, as it does for a run that
stands before it. The predicate index parks no run at a trend or waiting
for its first point; a run it parks inside the anchor step is woken by the
event that completes the step, and takes part as any run does.

Each event passes every run of its partition. Without `.partition_by()`,
those are the runs of all the groups, so the cost of an event grows with
the groups. A run of another group is told apart by two hashes, of the
values its keys hold and of the event's (`Fingerprint`), without its
condition being read, where reading it would change nothing and count
nothing. That takes keys that compare a field with the same field of an
earlier event and that the condition reads before its other equalities, a
boolean, a number or a string in each on both sides, no other step and no
absence of the run that reads the event's type, and a strategy that is not
strict contiguity. Two equal hashes prove nothing: the run reads the
event. A checkpoint keeps no hash; a run takes its own when an event first
asks for it. There is no index from hash to run: `.partition_by()` on the
key's field, which routes each event to its group's run when every event
the pattern reads carries that field, is the way to have many groups.

Groups are written, not read from which part of the condition refuses an
event. Read that way, every reading refused by a part on the anchor
(`v < first.v + 10`) or without the compared value would be a group of its
own: a climb past the anchor's bound would leave one run per reading, and
a rise after a fall would give one match per reading of the fall.

Three other rules were measured on the cases where the rules differ. With
any open run keeping new runs out, the first event of a fall stays the
base: a fall, then a rise, gives a match measured from the top of the fall,
or none. With a run in a trend keeping new runs out and no give-way, every
event of the fall opens a run, and the rise gives one match per event of
the fall. With a give-way at every refused event, a begun trend's included,
a rise followed by a dip and a drop gives two matches.

### Amendment (2026-12-27): what the strategies are in the papers

The names given to the strategies above are not those of the SASE+ paper.

- **The default, `SkipTillAnyMatch` and `.stam()`, is the paper's
  skip-till-next-match.** Every event that can start the pattern opens a run,
  and each step takes the next event that fits it. A run never leaves out an
  event that fits, which is what the paper's skip-till-any-match adds. Varpulis
  has no such strategy.
- **`SkipTillNextMatch` and `.stnm()` are the default with a rule of
  Varpulis's own**: an event that a run takes opens no other run.
- **`.subsets()` is not skip-till-any-match.** It gives the subsets of the
  events that the closures of a run took, up to the event that the next step
  takes. The other steps take the next event, as always.

What each does is unchanged, and so are the operators, so that the programs
that hold them still load. The guides describe the default by what it does.

### Amendment (2026-12-27): `.latest()`, one match per event

The two axes say which events a run takes, and how many matches it gives. Runs
that wait for the same event still give a match each: three logons and a service
make three alerts. A rule that wants one, for the service, had no word for it.

`.latest()` is a setting beside the two axes: of the runs that one event
completes, only the one that began last gives its matches. It was chosen over:

- **`.not(A)` after the pattern**, by which a later start ends the runs of the
  earlier ones. It reads as an exclusion, takes one clause for each step, and a
  pattern that has one holds nothing that it reads ahead of a source that lags,
  where a sequence alone does.
- **Reading all the sources of a pattern back in time order.** The matches would
  be those of time order, and each would come as late as the slowest source.

A match comes as soon as an event completes a run. Where a source lags, a run that
began later can come behind the event: it has given its match, and gives no other.
So the events that end a match are those of time order, each once, and the start
that the match shows can differ. It is refused (E094) where time can complete the
matches, where the last start is a closure's last event alone, and beside a
condition on the whole match, which would judge the last start's alone.

### Amendment (2027-01-01): `until`, the event that ends a closure

In `A -> all B until C`, the closure takes no B once a C has come, and the run goes on.
It is compiled as an absence before the closure and as an end in it. It is refused under
`.strict()` and on a trend (E096), where a closure ends by itself.

## Consequences

### Positive

- **Practitioner-friendly defaults**: most patterns "just work" without configuring a mode
- **Every subset available**: `.subsets()` enumerates them for users who need it
- **Orthogonal axes**: selection and emission can be combined freely
- **Bug fixed**: Kleene patterns now produce the correct number of matches per the chosen mode
- **Test suite strengthened**: `crates/varpulis-runtime/tests/sase_spec_compliance.rs` adds 15 oracle tests asserting exact match counts

### Negative

- **Breaking change for tests**: 18+ existing tests with weak `!is_empty()` assertions had to be updated to use explicit `.with_emission_mode(EmissionMode::Longest)` or strengthen their assertions
- **More API surface**: 6 new operators to learn (though only 1-2 are needed in practice)
- **Mode resolution complexity**: the `resolved_emission_mode()` logic must handle override > monotonic auto > default precedence
- **Drained variant overhead**: complete_run now returns one of 6 variants instead of 5, requiring caller updates in `process_partition_shared`/`process_runs_shared`

### Migration

Users on v0.10.0 or earlier with patterns like `Start -> all B as b -> End` should:
- Add `.longest()` if they want the previous "1 match at terminator" behavior
- Leave it (default `.each()`) if they actually wanted "1 match per B" — and benefit from the bug fix

## References

- **SASE+ (SIGMOD 2008)**: Agrawal, Diao, Gyllstrom, Immerman. "Efficient Pattern Matching over Event Streams." §2 (selection strategies), §4.2 (verbose and compressed output). DOI: [10.1145/1376616.1376634](https://doi.org/10.1145/1376616.1376634)
- **SIGMOD 2014**: Zhang, Diao, Immerman. "On Complexity and Optimization of Expensive Queries in Complex Event Processing." §5 (optimizations). DOI: [10.1145/2588555.2593671](https://doi.org/10.1145/2588555.2593671)
- `crates/varpulis-sase/src/types.rs::EmissionMode` — runtime enum
- `crates/varpulis-sase/src/advance.rs::complete_run` — dispatch logic
- `crates/varpulis-sase/src/engine.rs::resolved_emission_mode` — auto-resolution
- `crates/varpulis-runtime/tests/sase_spec_compliance.rs` — oracle tests
- `docs/guides/sase-patterns.md` — user guide with mode tables and examples
- ADR-004: SASE+ Semantics (predecessor — established the NFA architecture and the enumeration this ADR builds on)
