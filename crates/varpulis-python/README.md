# varpulis

Correlation rules on event streams, in your Python program: *this, then that, for the same user, within five minutes*.

```python
>>> import varpulis
>>> RULE = '''
... stream PasswordGuessed = Login where ok == false as failed
...     -> Login where ok == true and user == failed.user as opened
...     .within(5m)
...     .emit(user: failed.user, from: opened.ip)
... '''
>>> rule = varpulis.Program(RULE)
>>> events = [
...     {"event_type": "Login", "timestamp": "2026-12-27T10:00:00Z", "user": "alice", "ip": "10.0.0.9", "ok": False},
...     {"event_type": "Login", "timestamp": "2026-12-27T10:00:10Z", "user": "bob", "ip": "10.0.0.4", "ok": True},
...     {"event_type": "Login", "timestamp": "2026-12-27T10:00:40Z", "user": "alice", "ip": "10.0.0.9", "ok": True},
... ]
>>> for alert in rule.run(events):
...     print(alert)
{'event_type': 'PasswordGuessed', 'timestamp': '2026-12-27T10:00:40Z', 'user': 'alice', 'from': '10.0.0.9'}

```

The rules are written in VPL, the language of [Varpulis](https://www.varpulis-cep.com): sequences, absences, repeated events, windows, joins. The engine is a library in Rust; the package starts no server and connects to nothing. Its events come from your program: a file, a queue, a web hook.

## A log file

`run` takes a file of JSON lines as it is opened, and gives the results as they come. With the three logins above in `events.jsonl`, one per line:

```python
>>> with open("events.jsonl", "rb") as log:
...     for alert in varpulis.Program(RULE).run(log):
...         print(alert)
{'event_type': 'PasswordGuessed', 'timestamp': '2026-12-27T10:00:40Z', 'user': 'alice', 'from': '10.0.0.9'}

```

An event that cannot be read raises `varpulis.Error` with its number, which is that of its line: `event 3: …`.

## Events

An event is a mapping, such as a `dict`, or the text of a JSON object. It says what it is in `event_type`. `event_type=`, on `feed` and on `run`, gives the type of an event that has no `event_type` field, whatever its `type` says; without it, such an event is read as a line of a file, by its `type` or its `EventID` and `Channel`.

It says when it happened in `timestamp` or `@timestamp`, as RFC 3339 text or as a `datetime` with a time zone (`timestamp` takes milliseconds since 1970 too), or in `ts`, in milliseconds since 1970. A `datetime` without a time zone, or a `date`, raises `varpulis.Error`: no time zone is guessed. Write `t.replace(tzinfo=timezone.utc)` for a time in UTC, `t.astimezone()` for a local one. An event without a time is at the time of the last one that gave one, and at the machine's while none has.

## As events happen

The time of a program is that of its events. With `live=True` it goes by the clock of the machine, and an event without a time is of now. Call `tick` while nothing comes, for what waits for an absence or for the end of a window. An event type that sends nothing for ten seconds no longer holds the clock back (`idle=` sets another delay). Here another thread fills a queue:

```python
>>> import queue, threading
>>> def watch(events, program):
...     """Print the alerts of the events of a queue, until it gives None."""
...     while True:
...         try:
...             event = events.get(timeout=1)
...         except queue.Empty:
...             alerts = program.tick()
...         else:
...             if event is None:
...                 return
...             alerts = program.feed(event)
...         for alert in alerts:
...             print(alert)
>>> events = queue.Queue()
>>> def source():
...     events.put({"event_type": "Login", "timestamp": "2026-12-27T10:00:00Z", "user": "alice", "ip": "10.0.0.9", "ok": False})
...     events.put({"event_type": "Login", "timestamp": "2026-12-27T10:00:40Z", "user": "alice", "ip": "10.0.0.9", "ok": True})
...     events.put(None)
>>> threading.Thread(target=source).start()
>>> watch(events, varpulis.Program(RULE, live=True))
{'event_type': 'PasswordGuessed', 'timestamp': '2026-12-27T10:00:40Z', 'user': 'alice', 'from': '10.0.0.9'}

```

## What a program writes

The lines of `.log()` and `.alert()` go to the `logging` logger `varpulis`, at their level (`trace` is 5), and so do the engine's own warnings. `.print()` writes on the standard error of the process, past `sys.stderr`.

## What is open survives a restart

`snapshot` gives the open sequences, windows and counts as bytes, and `restore` puts them back in the same program:

```python
>>> before = varpulis.Program(RULE)
>>> before.feed({"event_type": "Login", "timestamp": "2026-12-27T10:00:00Z", "user": "alice", "ip": "10.0.0.9", "ok": False})
[]
>>> after = varpulis.Program(RULE)
>>> after.restore(before.snapshot())
>>> after.feed({"event_type": "Login", "timestamp": "2026-12-27T10:00:40Z", "user": "alice", "ip": "10.0.0.9", "ok": True})
[{'event_type': 'PasswordGuessed', 'timestamp': '2026-12-27T10:00:40Z', 'user': 'alice', 'from': '10.0.0.9'}]

```

## What is wrong is said

A rule that cannot mean what it says is refused, with its place and what to write; `warnings` holds what looks wrong and still runs. An event that cannot be read raises `varpulis.Error` too. `losses()` counts what a program had to leave out, such as an event without a readable time.

One package for each system serves every CPython from 3.10 on (not its free-threaded build). To build it from the sources: `pip install maturin`, then `maturin develop --release` in [`crates/varpulis-python`](https://github.com/varpulis/varpulis/tree/main/crates/varpulis-python) of the repository.
