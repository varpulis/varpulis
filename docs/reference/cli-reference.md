# CLI Reference

The `varpulis` command is the engine's command line. Three things, all
offline; running a program on a bus is a host's job — the reference host is
[Vejas](https://github.com/cpoder/vejas), where a `.vpl` file under
`detects/` is a unit ([ADR-008](../adr/008-engine-only-platform-retired.md)).

```bash
cargo install varpulis-cli
```

The [releases](https://github.com/varpulis/varpulis/releases) have a binary for
Linux, macOS and Windows.

None of the three connects to anything, reads a credentials profile or
creates a file: the connectors a program declares are checked, not used.

## `varpulis check <file>`

Parses the program and loads it into the engine. Prints `ok`, or the error
on stderr with exit code 1 — the same verdict a host gives before it starts
the program.

```bash
varpulis check examples/security-demo/detect_lateral_movement.vpl
```

## `varpulis parse <file>`

Prints the program's syntax tree, for when the error message is not enough.

```bash
varpulis parse examples/hvac_quickstart.vpl
```

## `varpulis simulate -p <program.vpl> -e <events.evt>`

Runs the program over an [event file](#event-files) and prints every emit
on stdout, one JSON object per line, its keys in alphabetical order. An emit
is an event a `.to()` takes, or a result that goes by none (see
[Output Routing](../language/syntax.md#output-routing)): an event that two
`.to()`s take is two lines. A line is the payload a host sends, and does not
say where it goes. Stdout holds nothing else, so the results can go to `jq`
as they are:

```bash
varpulis simulate -p examples/playground/kill-chain.vpl -e examples/playground/kill-chain.evt | jq .host
varpulis simulate -p examples/playground/missed-pickup.vpl -e examples/playground/missed-pickup.evt -v
```

What there is to say of the run goes to stderr:

- the program's warnings, those `varpulis check` prints;
- while it runs, what the program itself prints and logs with
  [`.print()`, `.log()` and `.alert()`](../language/syntax.md#print-and-log),
  the engine's own warnings, and with `-v` each input event as it is fed;
- at the end, what the run lost: a line for each loss counter that is not
  zero, as `late_events: 2 (events dropped for coming too late)`. These are
  the counters a host reads with `Program::losses`
  ([what each one counts](../language/syntax.md#conditions-without-a-value));
- last, the number of events in and of emits out.

A simulation gives what a host gives with the same program and the same
events. Time is the events' own: `.within()`, windows and timers go by it
and never by the wall clock, so the same file gives the same output every
run.

## Event files

One event per line, in either of two forms, with comments and `BATCH`
lines between them:

```
# A comment. `//` starts one too.
SmbConnect { host: "ws-1", target: "srv-9" }    # 0 ms
BATCH 60000
ServiceStart { host: "srv-9", image: 'C:\Windows\psexesvc.exe' }
{"event_type": "ServiceStart", "host": "srv-9", "image": "svcupdate.exe"}
```

A line that is none of these is an error that gives its number, and the run
stops there without a result: `simulate` prints its results once the file is
read to its end. It reads the file as it goes: whatever the size of the file,
a run holds in memory what the program keeps open, and up to 16 MiB of results.
More of them wait in a temporary file, which is gone when the run ends.

### `Type { field: value, ... }`

The type is a name of letters, digits, `_` and `.`. The name of a field
that holds a space, a quote, a `:`, a comma or a bracket is written in
quotes or in backticks, as in `"cs method": "GET"`, which are not part of
it. After the closing brace comes a comment or nothing.

| A value written | is read as |
|-----------------|------------|
| `true`, `false` | a boolean |
| `null`, `nil` | null |
| `42`, `+42`, `-7` | an integer, so `+33612345678` is a number, a text only between quotes; `-0` is 0 |
| `2.5`, `1e3` | a float |
| `"..."`, `'...'` | the string a program reads between the same quotes ([Strings](../language/types.md#strings)): a backslash is a backslash, and between single quotes `''` stands for one |
| `[1, "a"]` | a list |
| anything else | the text as written, up to the comma or the closing bracket after it. Those between brackets of its own are part of it: `f(a, b)` and `{a: 1, b: 2}` are each one text |

A string in quotes is a string whatever it holds: `"007"` is not 7. A
number is finite: text that reads as a float past the floats or not a
number (`inf`, `nan`, `Infinity`, `1e400`), or as an integer past the
64-bit integers, is that text, a string. A text that holds a quote, a
comma, a bracket without its pair, or a `:` and a space is written between
quotes: `'27", curved'`, `"a, b"`.

### JSON lines

A line that starts with `{` is a JSON object, and it is read as a host
reads a payload: `event_type` names the event's type, and every other
field is a field of the event under its own name, with the value it has. A
number in a string (`"445"`) is a string.

```json
{"event_type": "SmbConnect", "timestamp": "2026-09-21T10:00:00Z", "host": "ws-1", "target": "srv-9"}
```

A host knows the type of a payload that does not name it: its bus says so.
In a file, such a line takes its type from its `type`, if that is a text,
or from the `EventID` and `Channel` of a Windows event: `EventID` 1 of a
Sysmon channel is a `SysmonProcessCreate`, `EventID` 4624 of another one a
`WinEvent4624`. These stay fields of the event. A line that names no type
is an error.

A host and a file cut the same payloads to the same
[limits](../language/types.md#what-one-json-event-may-hold).

### The time of a line

The file has a clock. It starts at `1970-01-01T00:00:00Z`, and holds the
time of the last line that has one. An event's time is the first of these
the line has:

1. the time written in front of the event, from the start of the clock:
   `@100ms`, `@5s`, `@2m`, or `@100` for milliseconds, as in
   `@5s Login { user: "ana" }`;
2. after a `BATCH` line, the clock. `BATCH 60000` puts it at 60,000 ms from
   its start, up to the next `BATCH` or `@`;
3. the time its fields give, in the form they are written in and in the order
   a host reads them
   ([The time of an event](../language/syntax.md#the-time-of-an-event));
4. the clock.

So a file of events that carry their time needs no `BATCH`, and an event
without one, in either form, is at the time of the event before it.
