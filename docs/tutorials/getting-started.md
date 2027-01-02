# Getting Started

Varpulis is a complex-event-processing engine: it reads a stream of events
and says when a *pattern* of them has happened — this, then that, within
two minutes, for the same host. You write the pattern in VPL; the engine
runs as a library inside a host that owns the bus.

## Install the command line

```bash
cargo install varpulis-cli
varpulis --version
```

Without Rust, take the binary for Linux, macOS or Windows from the
[releases](https://github.com/varpulis/varpulis/releases).

## Write a program

`lateral.vpl` — an SMB connection followed, within two minutes, by a
service starting on the machine it connected to:

```vpl
event SmbConnect:
    host: str
    target: str

event ServiceStart:
    host: str
    image: str

stream LateralMovement = SmbConnect as smb
    -> ServiceStart where host == smb.target as svc
    .within(2m)
    .emit(rule: "lateral_movement", from: smb.host, to: svc.host, image: svc.image)
```

```bash
varpulis check lateral.vpl
```

`ok` means the program parses, the validator finds no error in it, and the
engine loads it. Anything else is the reason, with the line and a hint;
warnings (an unbounded closure, say) are printed and do not fail the check.

The `event` declarations above are optional. With them, `varpulis check`
knows every event type the program may read, so `SmbConect` is an error
instead of a stream that waits forever for an event type nobody sends.
Without any, the program is open: the engine takes a name it does not know as
an event type, and so does the check.

## Feed it events

`lateral.evt` — one event per line, `BATCH <ms>` sets the clock (an
[event file](../reference/cli-reference.md#event-files) can hold JSON lines
too):

```
SmbConnect { host: "ws-1", target: "srv-9" }
BATCH 60000
ServiceStart { host: "srv-9", image: "psexesvc.exe" }
```

```bash
varpulis simulate -p lateral.vpl -e lateral.evt
```

```json
{"event_type":"LateralMovement","from":"ws-1","image":"psexesvc.exe","rule":"lateral_movement","timestamp":"1970-01-01T00:01:00Z","to":"srv-9"}
```

Make the second batch `BATCH 180000` — three minutes — and nothing is
emitted: `.within(2m)` is judged in the events' own time, never against
the wall clock, so the same file gives the same answer every run.

## Watch a live log

`varpulis run` takes events as they come, one JSON object per line on its
standard input. In one terminal:

```bash
touch app.jsonl
tail -F app.jsonl | varpulis run -p lateral.vpl
```

In another:

```bash
echo '{"event_type": "SmbConnect", "host": "ws-1", "target": "srv-9"}' >> app.jsonl
echo '{"event_type": "ServiceStart", "host": "srv-9", "image": "svcupdate.exe"}' >> app.jsonl
```

The first terminal prints the alert at once. These events carry no time, so
each is at the time it came. With `--state lateral.state`, a sequence that is
open when the command stops goes on when it starts again
([the command's page](../reference/cli-reference.md)).

## Embed it

```toml
[dependencies]
varpulis-engine = "0.13"
```

```rust
use varpulis_engine::Program;

let mut program = Program::compile(include_str!("lateral.vpl"))?;
program.feed_json("SmbConnect", br#"{"@timestamp":"2026-09-21T10:00:00Z","host":"ws-1","target":"srv-9"}"#)?;
let emits = program.feed_json("ServiceStart", br#"{"@timestamp":"2026-09-21T10:01:00Z","host":"srv-9","image":"psexesvc.exe"}"#)?;
assert_eq!(emits[0].to_json()["rule"], "lateral_movement");
```

A payload's `@timestamp` (RFC 3339), else its `timestamp` (epoch
milliseconds or RFC 3339), else its `ts` (epoch milliseconds), is the
event's time; a string `event_type` names its type, else the one you pass.
If your bus knows when it stored each payload,
`program.feed_json_at(event_type, payload, TimeHint::None, stored)` says when it
came: a payload whose fields give no time takes that one, and [none is read at a
later time](../language/syntax.md#the-time-of-an-event). A live host sets an
idle grace as well, for what waits on a source that goes quiet
([When windows close](../reference/windows-aggregations.md#when-windows-close)).
`program.snapshot()` gives you the engine's state as bytes — open sequences
with their deadlines, windows, joins — and `restore()` puts it back into a
fresh program of the same source. A program that has no place for what it
holds, because a step or the length of a window changed, refuses it, names the
stream, and stays as it was. A rule that holds nothing at the time can change,
or go: the others go on. Start the program without a snapshot that it refuses,
or give it its state back: feed it again the events you kept, in the order they
came, each with its arrival, as far back as
`program.reach()` says where they come in order within their type, or late by
no more than the `.watermark()`, and by how much more where yours can come
later. Drop the results that come out of them, which you have had already: from
the next event on, the results are those of a program that never stopped. An
event that comes further behind its type keeps its match open that much longer,
so a host whose sources lag goes as much further back. `reach()` is `None`
where only the events from the first one on would do, as for a window.

## Run it on a bus

The engine opens no socket. The reference host is
[Vejas](https://github.com/cpoder/vejas): put `lateral.vpl` under
`detects/`, and it is a unit with a durable JetStream consumer over its
`.from()` subjects, emit before ack, a snapshot every few seconds and
resume by sequence after a crash. See *Detect units* in the Vejas book.

## Next

- [The language](../language/overview.md) — events, streams, operators.
- [SASE+ semantics](../adr/004-sase-plus-semantics.md) — what a sequence
  means, exactly.
- [Scenarios](../scenarios/) — fraud, kill chains, predictive maintenance.
