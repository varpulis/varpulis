# Varpulis - Overview

## Vision

Varpulis is a next-generation streaming analytics engine combining:
- An intuitive, event-oriented syntax (VPL)
- SASE+ pattern matching, Kleene closures included
- A unified approach to streams and patterns that simplifies development

## Project Name

**Varpulis** - In Slavic mythology, Varpulis is the spirit/companion of the thunder god, associated with violent winds and storms. This name evokes:
- **Speed**: Fast winds carrying events
- **Power**: Storm force to process millions of events
- **Flow**: Continuous movement of data streams

## Target Language

**Rust** - chosen for:
- Native performance (required for high-frequency CEP)
- Memory safety without garbage collector
- SIMD support and low-level optimizations
- Easy deployment (static binary)

## Main Components

1. **Compiler** - VPL → Optimized IR compilation
2. **Runtime Engine** - Processing graph execution
3. **Pattern Matcher** - Pattern detection with SASE+
4. **Hamlet Engine** - Multi-query trend aggregation, refused at load until it is rewritten (E090)
5. **State** - In memory, given to the host as a snapshot and restored from one
6. **Loss counters** - What the engine dropped, which the host reads (`Program::losses`)

## Feature Status

| Feature | Status | Notes |
|---------|--------|-------|
| Basic stream processing | ✅ Implemented | Filter, aggregate, emit |
| Count-based windows | ✅ Implemented | Tumbling and sliding |
| Time-based windows | ✅ Implemented | Tumbling and sliding |
| Partitioned windows | ✅ Implemented | partition_by() with any window type |
| Join operations | ✅ Implemented | Inner of any number of sources, left, right and full of two |
| Sequence patterns | ✅ Implemented | followed-by, within timeout |
| Hamlet trend aggregation | Refused at load (E090) | Until it is rewritten |
| User-defined functions | ✅ Implemented | fn keyword (parsed, basic eval) |
| Connectors | ✅ Declared | `connector`, `.from()` and `.to()` are given to the host, which opens the connections |
| Snapshots | ✅ Implemented | `Program::snapshot` and `Program::restore`; the host stores the bytes. `Program::reach`: how far back the events go that give the state back without them |
| Contexts, `.concurrent()` | Refused at load (E101, E090) | A program runs on one thread; run several programs to use several cores |
| Lookups (`.enrich()`) | Refused at load (E103) | The host enriches the event before feeding it |

## See Also

- [VPL Language](../language/overview.md)
