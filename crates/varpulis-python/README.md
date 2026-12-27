# varpulis

Correlation rules on event streams, in your Python program: *this, then that, for the same user, within five minutes*.

```python
>>> import varpulis
>>> rule = varpulis.Program('''
... stream PasswordGuessed = Login where ok == false as failed
...     -> Login where ok == true and user == failed.user as opened
...     .within(5m)
...     .emit(user: failed.user, from: opened.ip)
... ''')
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

`run` takes a file of JSON lines as it is opened, and gives the results as they come:

```text
with open("events.jsonl", "rb") as log:
    for alert in varpulis.Program(rule).run(log):
        ...
```

An event says what it is in `event_type` (or `type`), and when it happened in `timestamp`, `@timestamp` or `ts`. For lines that do not name their type, `run(log, event_type="Login")` gives it.

## As events happen

The time of a program is that of its events. With `live=True` it goes by the clock of the machine: call `tick` while nothing comes, for what waits for an absence or for the end of a window. An event type that sends nothing for ten seconds no longer holds the clock back (`idle=` sets another delay).

```text
program = varpulis.Program(rule, live=True)
while True:
    for alert in program.feed(event) if (event := next_event(timeout=1)) else program.tick():
        ...
```

## What is open survives a restart

`snapshot` gives the open sequences, windows and counts as bytes, and `restore` puts them back in the same program:

```python
>>> before = varpulis.Program("stream Pair = A as a -> B as b\n    .within(1h)\n    .emit(a: a.n, b: b.n)")
>>> before.feed({"event_type": "A", "timestamp": "2026-12-27T10:00:00Z", "n": 1})
[]
>>> after = varpulis.Program("stream Pair = A as a -> B as b\n    .within(1h)\n    .emit(a: a.n, b: b.n)")
>>> after.restore(before.snapshot())
>>> after.feed({"event_type": "B", "timestamp": "2026-12-27T10:30:00Z", "n": 2})
[{'event_type': 'Pair', 'timestamp': '2026-12-27T10:30:00Z', 'a': 1, 'b': 2}]

```

## What is wrong is said

A rule that cannot mean what it says is refused, with its place and what to write; `warnings` holds what looks wrong and still runs. An event that cannot be read raises `varpulis.Error` too. `losses()` counts what a program had to leave out, such as an event without a readable time.

One package for each system serves every Python from 3.10 on. To build it from the sources: `pip install maturin`, then `maturin develop --release` in this folder.
