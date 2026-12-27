# ADR-004: SASE+ Semantics for Pattern Matching

**Status:** Accepted
**Date:** 2026-02-17
**Amended:** 2026-12-22, the load refuses `.forecast()` (E090) until it is rewritten; the forecasting module this record names, and `active_run_snapshots()`, which it read, are gone
**Amended:** 2026-12-27, the default selection has its right name, skip-till-next-match, and the references are the papers this record draws on
**Authors:** Varpulis Team

## Context

The core capability of Varpulis is **complex event processing (CEP)**: detecting meaningful patterns across a stream of events ordered in time. The pattern language must support:

- **Sequence patterns**: Event A must be followed by Event B within a time window
- **Kleene closure**: Zero-or-more (A*) or one-or-more (A+) occurrences of an event type between the anchor events
- **Negation**: A pattern is complete only if a forbidden event type does NOT occur during a window
- **Conjunction**: Both of two event types must occur (in any order)
- **Temporal constraints**: The entire pattern must complete within a fixed duration
- **Partition-by**: Patterns are tracked independently per key value (e.g., `session_id`)
- **Cross-event predicates**: A predicate on event B can reference a captured value from event A (`b.price > a.threshold`)

Additionally, the Kleene closure requirement raises a combinatorial challenge: if 100 events of type B match the `all B` Kleene clause between A and C, there are 2^100 - 1 possible B-subsequences, each a match under skip-till-any-match. This must be handled without exponential memory or time.

## Decision

Varpulis matches patterns as **SASE** (Wu, Diao, and Rizvi, SIGMOD 2006) and **SASE+** (Agrawal, Diao, Gyllstrom, and Immerman, SIGMOD 2008) do, with an NFA that keeps the events each run has taken, and with several extensions specific to Varpulis's needs.

### Core: NFA-based pattern matching

Each VPL stream with a sequence pattern (using `->`) is compiled to a Non-deterministic Finite Automaton (NFA) by `NfaCompiler`. Pattern runs (`ActiveRun`) track the current NFA state and the events captured so far. When an event arrives, all active runs are advanced; runs that reach the accept state produce output events.

The `SaseEngine` maintains the set of active runs and the event skip strategy. Varpulis implements:

- **Skip-till-next-match** (the default): a new run starts on every event that matches the first NFA state, without waiting for previous runs to complete, so matches can overlap. A run passes over the events that do not fit its step, and takes the next one that does.
- **One role per event** (`.stnm()`): as the default, and an event that a run takes opens no other run ([ADR-006](006-emission-modes.md)).
- **Strict contiguity** (`.strict()`): each step takes the very next event that the pattern receives.

Varpulis does not implement the **skip-till-any-match** of the SASE+ paper, under which a run may also leave out an event that fits its step. `.subsets()` gives the subsets of what the closures of a run took, up to the event that the next step takes.

### Extension 1: Kleene closure with ZDD enumeration

For Kleene states (`A+`, `A*`), the NFA uses a self-loop transition. The `varpulis-zdd` crate provides a Zero-suppressed Binary Decision Diagram (ZDD) that compactly represents the powerset of accumulated Kleene events.

When a run reaches an accept state after a Kleene closure, `enumerate_with_filter` traverses the ZDD to produce all valid subsets of Kleene events that satisfy any postponed predicates (see below). This converts the 2^n representation into actual match instances, bounded by `MAX_ENUMERATION_RESULTS = 10_000` and `MAX_KLEENE_EVENTS = 20` to prevent runaway memory consumption.

Reaching `MAX_KLEENE_EVENTS` is reported rather than absorbed: the validator warns (W003) on any unbounded closure, the first drop in a run is logged, and the resulting match carries `_kleene_truncated` with the number of events dropped. A bound that silently changes the answer is indistinguishable from a wrong answer.

*Amended (2026-12-23):* the cap bounds the list of events that each closure of a pattern has, which is what the ZDD enumerates, and not the closure. A closure goes on past its list and ends where a shorter one would: at the event that the next step takes, at the deadline of an absence after it, or, for a trend, at its own fall. The run keeps the last event the closure took, which is what `alias.field` reads, and `_kleene_truncated` is how many events the closures of the match took past their lists, which `match_count` counts with the others.

The ZDD representation is the key insight: 100 Kleene events produce ~100 ZDD nodes rather than 2^100 explicit subsets. The subsets are materialized lazily only at enumeration time, and only those passing the filter are emitted.

*Amended (2026-12-24):* every subset of what the closures list is a match, since no condition is put off to the enumeration (see below): there is nothing to filter, and nothing for a diagram to share. The subsets are counted off instead. A number for each closure says which of its events a match takes, the last one listed in the lowest bit; counted up from 1, the last closure's first, the numbers give each subset once, in one order, and each match is made when the one before it is done with ([ADR-009](009-evaluation-budget.md)). A run holds the events that its closures took and nothing else, and `varpulis-sase` does not use `varpulis-zdd`.

### Extension 2: Predicate classification (SIGMOD 2014 §5.2)

Predicates on Kleene events are classified at compile time:

- **Contiguous predicates** (e.g., `b.price > 10`): evaluate eagerly during Kleene accumulation, discarding non-matching events immediately.
- **Inconsistent predicates** (e.g., `b.price > a.price` where `a` is captured from a prior state): cannot be evaluated until the specific combination of events is materialized. These are **postponed** to the enumeration phase.

The `classify_predicate` function assigns each predicate to `PredicateClass::Contiguous` or `PredicateClass::Inconsistent`. Postponed predicates are stored in `state.postponed_predicate` on the Kleene NFA state.

*Amended (2026-11-29):* the compiler no longer postpones a closure's condition. Inside a step, the evaluator reads `alias.field` from the last event the closure took (`push_at_kleene()` keeps it in `captured`), so a condition that references the closure's own alias is judged on each event as it arrives, written as a plain comparison (`v > x.v`) or inside an expression (`v > x.v * 1.1`), and both forms give the same matches. The enumeration of `state.postponed_predicate` remains for a condition set there through the Rust API, and it does not decide as the judgment on each event does: it judges each event of a combination against the one before it in that combination, so never a combination's first event, and it gives a match for every combination of the closure's events that passes, where the judgment on each event gives one.

*Amended (2026-12-24):* a condition is judged as an event reaches its step, and no other time. A state of the NFA holds no postponed condition, and a run none to judge at its end. `classify_predicate` still says of a condition which of the two classes it is in.

### Extension 3: Temporal negation

Negation states (`StateType::Negation`) implement the absence-of-event constraint from the original SASE paper. A run in a negation state is invalidated (not completed) if a forbidden event type arrives during the window. A run that survives the window boundary without seeing the forbidden event proceeds to the continue state.

The `negation_info` field on a negation state stores the forbidden event type, the predicate to apply to candidate forbidden events, and the ID of the continue state to transition to upon timeout.

### Extension 4: AND conjunctions

`AND(A, B)` patterns (both A and B must occur, in any order) are implemented via `StateType::And` with an `AndConfig` listing the required branches. When a run is in an AND state, it collects events for each branch; the run advances when all branches are satisfied.

### Extension 5: Temporal windowing

`SasePattern::Within(pattern, duration)` wraps any sub-pattern. Active runs track a `start_time` and are pruned when they age beyond the window. This is evaluated lazily on each event arrival rather than via a background timer, avoiding wakeup overhead for inactive runs.

### Extension 6: Partition-by

Varpulis stores separate NFA run sets per partition key, as the partitioned stacks of the SASE paper do. When a VPL stream uses `.partition_by(field)`, the `SaseEngine` shards `active_runs` into a `HashMap<PartitionKey, Vec<ActiveRun>>`. Runs in different partitions are completely independent and do not interfere.

### VPL syntax

VPL expresses SASE+ patterns using the `->` operator:

```vpl
stream FraudAlert = Login as login
    -> all Transaction where amount > 1000 as txn
    -> Logout
    .within(30m)
    .where(txn.merchant != login.home_country)
    .emit(alert: "suspicious", user: login.user_id)
```

The `all` keyword before an event type enables Kleene plus (`+`) semantics. Without `all`, the event type matches once (standard sequence). The `.within(duration)` operator adds a temporal constraint. Cross-event predicates in `.where()` are handled by the engine's `eval_filter_expr` function, which resolves field references against the captured event map.

## Alternatives Considered

### Automata-based CEP without ZDD (explicit enumeration)

The simplest alternative is to store Kleene events in a `Vec` and enumerate all subsets explicitly at accept time.

Rejected because exponential blowup is real and unavoidable in practice. Industrial event streams regularly produce 20-50 events of a single type in a burst (e.g., sensor readings, transaction events). A 30-event Kleene closure with explicit enumeration produces ~10^9 combinations. The `MAX_KLEENE_EVENTS = 20` safety cap would still be necessary, but approaches it without a compact intermediate representation.

The ZDD approach defers materialization and provides a compact canonical form for the subset space, enabling the `enumerate_with_filter` to short-circuit branches that fail the postponed predicate early.

### Esper (JVM)

Esper is the dominant open-source CEP engine on the JVM. It implements EPL (Event Processing Language), a SQL-like pattern language with its own execution model.

Rejected because:
- Varpulis targets Rust for memory safety and performance. Embedding a JVM dependency is out of scope.
- EPL's pattern matching uses a different execution model (lazy evaluation trees) that does not map cleanly to the NFA-based SASE+ semantics Varpulis requires for the PST forecasting integration.

### FlinkCEP (pattern API)

Apache Flink includes a CEP library (FlinkCEP) with NFA-based pattern matching.

Rejected because:
- Flink is a distributed stream processing framework; embedding it in Varpulis would introduce a large JVM dependency and an incompatible execution model.
- FlinkCEP's pattern API does not expose the NFA structure needed for the PST/Pattern Markov Chain forecasting integration (ADR-004 is a prerequisite for the PST feature: the PMC is built directly from the SASE NFA by reading `nfa()` and `active_run_snapshots()`).

### Rule-based CEP engines

Simpler engines match events against a list of rule predicates without an NFA, triggering actions when all conditions in a rule are satisfied.

Rejected because rule-based engines cannot express temporally-ordered patterns (A must precede B must precede C) or Kleene closure without encoding them as ad-hoc state machines. The NFA model handles arbitrary pattern compositions uniformly.

## Consequences

### Positive

- The NFA model is that of the SASE and SASE+ papers, so what a run does can be checked against their definitions.
- ZDD-based enumeration makes Kleene patterns tractable for typical burst sizes (up to 20 events). The `MAX_KLEENE_EVENTS` and `MAX_ENUMERATION_RESULTS` safety caps prevent pathological memory consumption.
- Predicate postponement (SIGMOD 2014 §5.2) allows cross-event predicates to coexist with Kleene accumulation: contiguous predicates prune early during accumulation, inconsistent predicates are deferred to enumeration. This avoids either incorrect early pruning or excessive state accumulation.
- The NFA structure is inspectable at runtime via `SaseEngine::nfa()`. The PST forecasting module reads the NFA's states and transitions to build a Pattern Markov Chain, enabling pattern completion probability estimates without duplicating pattern structure.
- `active_run_snapshots()` exposes lightweight copies of active run states (NFA state ID, captured event count, start time) to the PST module, enabling online forecasting as patterns partially match.

### Negative

- The `MAX_KLEENE_EVENTS = 20` cap means patterns with more than 20 matching Kleene events in a single burst produce partial results. Users working with high-cardinality Kleene patterns must be aware of this limit.
- Implementing the `enumerate_with_filter` ZDD traversal correctly is subtle: the code must traverse ZDD nodes in the correct topological order and apply the postponed predicate to each enumerated subset without materializing the entire powerset.
- Negation with temporal windows requires careful handling of the timeout transition: a run in a negation state must survive until the window expires, during which it holds references to all previously captured events. For long windows with many active runs, this can be memory-intensive.
- The AND state implementation (`StateType::And`, `AndConfig`) is more complex than the sequence case because partial satisfaction of branches must be tracked across multiple events arriving in arbitrary order.
- Partition-by sharding means that a stream with `N` distinct partition keys has `N` independent run sets. For high-cardinality keys (e.g., user IDs in a multi-tenant service), memory scales with the number of distinct partition values × average active runs per partition.

## References

- **SASE (SIGMOD 2006)**: Eugene Wu, Yanlei Diao, Shariq Rizvi. "High-Performance Complex Event Processing over Streams." pp. 407-418. DOI: [10.1145/1142473.1142520](https://doi.org/10.1145/1142473.1142520). Sequences run by an NFA, negation, and stacks partitioned by a field.
- **SASE+ (SIGMOD 2008)**: Jagrati Agrawal, Yanlei Diao, Daniel Gyllstrom, Neil Immerman. "Efficient Pattern Matching over Event Streams." pp. 147-160. DOI: [10.1145/1376616.1376634](https://doi.org/10.1145/1376616.1376634). Kleene closure, and the selection strategies (section 2).
- **Postponed predicates (SIGMOD 2014)**: Haopeng Zhang, Yanlei Diao, Neil Immerman. "On Complexity and Optimization of Expensive Queries in Complex Event Processing." pp. 217-228. DOI: [10.1145/2588555.2593671](https://doi.org/10.1145/2588555.2593671). The classes of predicates on a closure (section 5.2).
- **ZDD (DAC 1993)**: Shin-ichi Minato. "Zero-Suppressed BDDs for Set Manipulation in Combinatorial Problems." pp. 272-277. DOI: [10.1145/157485.164890](https://doi.org/10.1145/157485.164890).
- `crates/varpulis-runtime/src/sase.rs` — SASE+ NFA implementation
- `crates/varpulis-sase/src/kleene.rs`, `completed.rs` — what the closures of a run hold, and the matches made of it one at a time
- `crates/varpulis-zdd/` — ZDD library, for the shared trends of several queries (`varpulis-runtime`, `zdd_unified/`)
- `docs/guides/sase-patterns.md` — User-facing SASE pattern documentation
- `crates/varpulis-runtime/src/pst/markov_chain.rs` — Pattern Markov Chain, which consumes the NFA for forecasting
