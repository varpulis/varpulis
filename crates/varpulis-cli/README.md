# varpulis

The engine's command line:

```bash
varpulis check program.vpl                     # parse it, load it into the engine: "ok" or the error
varpulis parse program.vpl                     # the syntax tree
varpulis simulate -p program.vpl -e events.evt # run it over an event file; one JSON object per emit
tail -F app.jsonl | varpulis run -p program.vpl # run it over events as they come, one JSON object per line
```

Results go to stdout, and nothing else does: warnings, what the program
prints and logs, and what the run lost go to stderr. The
[command reference](https://github.com/varpulis/varpulis/blob/main/docs/reference/cli-reference.md)
describes the event files `simulate` reads, and how `run` keeps its state from
one run to the next.

Running a program on a bus is a host's job. The reference host is
[Vejas](https://github.com/cpoder/vejas), where a `.vpl` file under
`detects/` is a unit with a durable consumer, snapshots and replay.
