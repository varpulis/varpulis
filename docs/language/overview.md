# VPL - Overview

## Design Philosophy

- **Everything is a Stream**: No artificial distinction between listeners/streams
- **Declarative**: User describes WHAT, not HOW
- **Composable**: Operations chain naturally
- **Type-safe**: Error detection at compile time
- **Observable**: The engine counts what it drops, and its host reads the counts
- **Pythonic**: Python-inspired syntax (blocks told by their indentation, clarity)

## Quick Example

```vpl
# Simple stream definition
stream Trades = TradeEvent

# Filtering and aggregation
stream HighValueTrades = Trades
    .where(price > 10000)
    .window(5m)
    .aggregate(
        total: sum(price),
        count: count()
    )
    .emit(total: total, count: count)

# A sequence: two large trades of one account within 5 minutes
stream FraudAlert = TradeEvent where price > 10000 as first
    -> TradeEvent where price > 10000 and account == first.account as second
    .within(5m)
    .emit(
        alert_type: "fraud",
        severity: "high",
        account: first.account
    )
```

## Differences from Python

| Aspect | Python | VPL |
|--------|--------|------------|
| **Paradigm** | Imperative/OO | Declarative/Stream |
| **Typing** | Dynamic | Static with inference |
| **Indentation** | Required | Required in [blocks](syntax.md#blocks) |
| **Async** | `async/await` | None: events are processed one at a time, in order |
| **Null** | `None` | `null` with optional types |

## Key Concepts

### Streams
A stream is a potentially infinite sequence of typed events.

### Events
An event is an immutable record with a timestamp.

### Windows
Temporal windows to bound computations on streams.

### Patterns
Detection rules on event sequences.

### Aggregations
Reduction functions on windows (sum, avg, count, etc.).

## See Also

- [Complete Syntax](syntax.md)
- [Type System](types.md)
- [Keywords](keywords.md)
- [Operators](operators.md)
- [Built-in Functions](builtins.md)
- [Formal Grammar](grammar.md)
