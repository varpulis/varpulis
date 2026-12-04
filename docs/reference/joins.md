# Joins Reference

Complete reference for stream join types in VPL.

> **Joins do not run in the engine as it ships.** They parse and pass
> `varpulis check`, but `varpulis simulate` and a Vejas detect unit run the
> engine's synchronous path, which refuses a join when it loads the program:
> `stream 'X' is a join, which the synchronous execution path does not
> implement`. No shipped command runs the asynchronous path since the platform
> was retired ([ADR-008](../adr/008-engine-only-platform-retired.md)). To correlate two event types today, use a
> sequence, which runs everywhere: `A as a -> B where key == a.key as b` with
> `.within(5m)`.

## Join Types

| Type | Syntax | Left Preserved | Right Preserved | Null Fill |
|------|--------|----------------|-----------------|-----------|
| Inner | `join(...)` | Only matched | Only matched | None |
| Left | `left_join(...)` | All | Only matched | Right-side nulls |
| Right | `right_join(...)` | Only matched | All | Left-side nulls |
| Full | `full_join(...)` | All | All | Both sides |

---

## Inner Join

Produces output only when both sides have matching events within the window.

**Syntax:**
```vpl
stream Result = join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
.window(5m)
.emit(...)
```

**Behavior:**
- Events are buffered per side within the window
- When a new event arrives, it is matched against buffered events from the other side
- Only matching pairs produce output
- Unmatched events expire silently when the window closes

---

## Left Join

All left-side events produce output. Right-side fields are `null` when no match exists.

**Syntax:**
```vpl
stream Result = left_join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
.window(5m)
.emit(...)
```

**Behavior:**
- Every left event is guaranteed to produce at least one output event
- If a matching right event exists, fields are joined normally
- If no matching right event exists within the window, right-side fields are `null`
- Unmatched left events emit at window close (or immediately if configured)

**Use cases:**
- Find orders without payments
- Enrich events with optional reference data
- Detect missing acknowledgments

---

## Right Join

All right-side events produce output. Left-side fields are `null` when no match exists.

**Syntax:**
```vpl
stream Result = right_join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
.window(5m)
.emit(...)
```

**Behavior:**
- Mirror of left join: every right event produces output
- Left-side fields are `null` when unmatched

**Note:** `right_join(A, B)` is semantically equivalent to `left_join(B, A)` with swapped field references.

---

## Full Join

All events from both sides produce output.

**Syntax:**
```vpl
stream Result = full_join(
    stream Left = LeftEvent,
    stream Right = RightEvent.on(Left.key == Right.key)
)
.window(5m)
.emit(...)
```

**Behavior:**
- Matched pairs produce output with all fields populated
- Unmatched left events produce output with null right-side fields
- Unmatched right events produce output with null left-side fields

**Use cases:**
- Reconciliation (detect mismatches from either side)
- Data quality monitoring
- Complete audit trails

---

## Join Conditions

### Simple Equality

```vpl
.on(Left.key == Right.key)
```

### Composite Keys

```vpl
.on(Left.customer_id == Right.customer_id
    and Left.region == Right.region)
```

### Multi-Stream Joins

```vpl
stream Result = join(
    stream A = EventA,
    stream B = EventB.on(A.id == B.a_id),
    stream C = EventC.on(A.id == C.a_id)
)
.window(5m)
.emit(...)
```

Multi-stream joins evaluate pairwise: A matches B, then the result matches C.

---

## Window Interaction

A join needs a time window, `.window(<duration>)`. When an event comes, it
is matched with the latest event of each other side that has its key and is
stamped at most that long before it. Two keys are one when `==` calls them
equal, as for a partition: `7` and `7.0` join, `7` and `"7"` do not. An event
without its key field joins nothing, and counts in `filters_without_value`. A join without a window, or with a
count, a slide or a session gap, is refused when the program loads (E013).
Without one it kept its events a minute, whatever the program said, and it
read no count, slide or gap.

### Window Time

A join's window, like every window, closes on the time its events carry.
`.window()` reads a size and `sliding:`, and nothing else: a `policy:`
argument was read as a one-minute slide, and is now refused (E080).

---

## Null-Fill Behavior

For outer joins, unmatched fields are filled with VPL `null`:

```vpl
# Detect null-filled fields
.where(Right.field == null)      # Unmatched right
.where(Left.field != null)       # Matched left

# Provide defaults
.emit(
    value: if Right.amount != null then Right.amount else 0
)
```

Null comparisons follow SQL semantics:
- `null == null` evaluates to `false`
- `null != value` evaluates to `true`
- Use `== null` / `!= null` for null checks

---

## Performance Notes

- **Buffer size**: Each side buffers events within the window. Memory is `O(events_per_window × 2)`
- **Match complexity**: each side's buffer is keyed by the join key's value, so a new event is compared only with the buffered events that share its key
- **Window size**: Smaller windows reduce memory and improve match latency

### No Partitioning Needed

A join clause takes nothing but `.on(...)`, so `.partition_by()` cannot be put
inside `join(...)`, and it would not help: the buffers are already keyed by the
join key, as the match complexity above says.

```vpl
stream Result = join(
    stream A = EventA,
    stream B = EventB.on(A.key == B.key)
)
.window(5m)
.emit(key: A.key, a_value: A.value, b_value: B.value)
```

---

## Implementation

| Component | Location |
|-----------|----------|
| JoinType enum | `varpulis-core/src/ast.rs` |
| Join execution | `varpulis-runtime/src/engine.rs` |
| Null emission | `varpulis-runtime/src/join.rs` |

---

## See Also

- [Outer Joins Tutorial](../tutorials/outer-joins-tutorial.md) -- Step-by-step outer join examples
- [Language Tutorial Part 5: Joins](../tutorials/language-tutorial.md#part-5-joins) -- Inner join patterns
- [Windows & Aggregations Reference](windows-aggregations.md) -- Window types for joins
