# CLI Reference

The `varpulis` command is the engine's command line: it checks a program, runs
it over a file, or over the events that come on its standard input. Running a
program on a bus is a host's job — the reference host is
[Vejas](https://github.com/cpoder/vejas), where a `.vpl` file under
`detects/` is a unit ([ADR-008](../adr/008-engine-only-platform-retired.md)).

```bash
cargo install varpulis-cli
```

The [releases](https://github.com/varpulis/varpulis/releases) have a binary for
Linux, macOS and Windows.

The command connects to nothing and reads no credentials profile: the
connectors a program declares are checked, not used. It writes no file but the
one that [`run --state`](#the-state-of-a-run) names.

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
- at the end, when a type that the program reads had no event, a line that
  names those types, and the types of the file that the program does not read,
  the most frequent first, five of each at most (past a thousand types, those
  that came first are counted; a name past 200 bytes is cut and ends in `…`):
  `event types without an event: WindowsSecurity (the program reads 3). In the file and not read: SysmonProcessAccess (57024), WinEvent4658 (8830) and 41 others`.
  A type that a stream (`.emit as`) or a timer of the program makes is not
  counted among those it reads, though it can come from the file too;
- last, the number of events in and of emits out.

A simulation gives what a host gives with the same program and the same
events. Time is the events' own: `.within()`, windows and timers go by it
and never by the wall clock, so the same file gives the same output every
run.

## `varpulis run -p <program.vpl>`

Runs the program over the events that come on the standard input, as they
come, and prints each emit at once, in the form `simulate` prints it. A rule
watches a log that grows with nothing else to install:

```bash
tail -n 0 -F /var/log/app.jsonl | varpulis run -p lateral.vpl
journalctl -f -o json | varpulis run -p ssh.vpl --event-type Journal
```

A line is one event, a JSON object ([JSON lines](#json-lines)). One that holds
no event, or one of more than 8 MiB, is left out, and the next one is read.
Stderr has the number and the reason of the first, the second, the fourth and
so on, and says at the end how many there were.

| Option | What it does | Without it |
|--------|--------------|------------|
| `-t`, `--event-type <TYPE>` | names the type of a line that has no `event_type` | such a line takes its type as in a file |
| `-s`, `--state <FILE>` | keeps the program's state in this file ([below](#the-state-of-a-run)) | what is open is lost when the command stops |
| `--save-every <SECONDS>` | how long the state may go unwritten while events come | 5 |
| `--idle <SECONDS>` | how long an event type sends nothing before its clock goes on without it; `0` waits for its next event | 10 |

An event is at the time its fields give
([The time of an event](../language/syntax.md#the-time-of-an-event)), or at the
time it came when it has none. Timers go by the clock of the machine.

**While nothing comes, time goes on.** A payment that never arrives is raised,
and a window closes, about ten seconds after it is due: the time a source is
given to be late. Where one source can lag another by more, give `--idle` that
many seconds, or an event of the slower one can come after what waited for it
has closed.

Stderr has what `simulate` says there, the types without an event being those
of this run (`In the input and not read`), and each minute the loss counters
that have moved. One that is closed stops nothing; one that is open and never read
holds the command once its pipe is full.

The command ends well when its input ends, and on Ctrl-C or a SIGTERM. A second
one ends it at once, as a kill does.

A slow reader of the results holds the command, which reads on once they are
taken. At a stop, the events already read from the input are taken first, and
the reader has five seconds for what is left. What is still in the pipe that
feeds the command is gone with it: to lose nothing, stop the source first, and
the command ends by itself.

It fails when the program does not load, when its state is refused or cannot be
written, when its input gives an error, and when nobody reads what it prints any
more. In these last two cases its state is written too. The results nobody took
are lost, and the last line printed can be cut short.

### The state of a run

With `--state`, a sequence that is open when the command stops goes on in the
next run, and so do windows, joins and timers:

```bash
tail -n 0 -F /var/log/app.jsonl | varpulis run -p lateral.vpl --state lateral.state
```

The state is written when the command stops, and every five seconds while
events come. A command that is killed goes on from the last one written. What
it read since is not in it, and a result given since can come again. An input
that is a pipe is not read again: where no event may be missed, the program
runs in a host whose input keeps its place, as Vejas does.

Without `--state`, the end of the input is the end of the program: windows
close with what they hold, as at the end of a file.

The file goes with the program. A condition, an `.emit()` or another stream can
change between two runs. A state that has no place in the changed program is
refused, the command does not start, and the file stays as it is. It holds
events: its owner alone can read it.

Two files of the command's own stand beside it: `<file>.new`, where the state
is written before it takes the place of the file, and `<file>.lock`, which says
that a command is at work. Two commands do not share a state. Where `<file>` is
a link, the link stays, and these two files are beside the file it leads to.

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

A Windows event has the name of its log too, the one a Sigma rule reads it
by. The event is read under that name when the program reads it and does not
read the event's own: a program on `WindowsSecurity` reads
`{"EventID": 5145, "Channel": "Security"}`, and one on `WinEvent5145` reads it
under that name. The channel is compared without case. Where a stream of the
program is called `WindowsSecurity`, or makes that type, what reads that name
reads the stream alone. Call no stream by an event's own name: what reads
`stream WinEvent4624 = WindowsSecurity .where(EventID == 4624)` receives the raw
events, and the stream none.

An event takes one name. Of a program that reads both, this one is a
`WinEvent5145`, the streams on `WindowsSecurity` do not see it, and
`events_by_one_name` counts it on stderr. To add a rule of yours to rules that
read a log by its name, read that name too:
`WindowsSecurity .where(EventID == 5145)`.

| `Channel` | Type |
|---|---|
| `Security` | `WindowsSecurity` |
| `System` | `WindowsSystem` |
| `Application` | `WindowsApplication` |
| `Microsoft-Windows-Sysmon/Operational` | `WindowsSysmon` |
| `Microsoft-Windows-PowerShell/Operational`, `PowerShellCore/Operational` | `WindowsPowershell` |
| `Windows PowerShell` | `WindowsPowershellClassic` |
| `Microsoft-Windows-TaskScheduler/Operational` | `WindowsTaskscheduler` |
| `Microsoft-Windows-WMI-Activity/Operational` | `WindowsWmi` |
| `Microsoft-Windows-Windows Defender/Operational` | `WindowsWindefend` |

The other logs that have a name are listed in
[the table of the reader](https://github.com/varpulis/varpulis/blob/main/crates/varpulis-runtime/src/event_file/windows.rs).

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
without one, in either form, is at the time of the event before it. At its end,
`simulate` says on stderr how many events of JSON lines took that time for having
none of those fields.
