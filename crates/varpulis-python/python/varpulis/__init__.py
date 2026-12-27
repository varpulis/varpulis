"""Correlation rules on event streams, in your program.

>>> import varpulis
>>> rule = varpulis.Program('''
... stream PasswordGuessed = Login where ok == false as failed
...     -> Login where ok == true and user == failed.user as opened
...     .within(5m)
...     .emit(user: failed.user, from: opened.ip)
... ''')
>>> rule.feed({"event_type": "Login", "timestamp": "2026-12-27T10:00:00Z", "user": "alice", "ip": "10.0.0.9", "ok": False})
[]
>>> rule.feed({"event_type": "Login", "timestamp": "2026-12-27T10:00:40Z", "user": "alice", "ip": "10.0.0.9", "ok": True})
[{'event_type': 'PasswordGuessed', 'timestamp': '2026-12-27T10:00:40Z', 'user': 'alice', 'from': '10.0.0.9'}]

The language of the rules is VPL: https://www.varpulis-cep.com/docs/.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from datetime import date
from typing import Any, Union

from ._varpulis import Engine as _Engine
from ._varpulis import Error, __version__

__all__ = ["Error", "Program", "check", "__version__"]

#: An event: a mapping of its fields, or the text of a JSON object.
Event = Union[Mapping[str, Any], str, bytes]


class Program:
    """A VPL program with its running state: the events come in, the results come out.

    The time of a program is that of its events: a log of last week gives the
    alerts it would have given last week. With ``live=True`` it goes by the
    clock of the machine: call :meth:`tick` while no event comes, so that what
    waits for an absence or for the end of a window does not wait for the next
    event. ``idle`` is then how many seconds an event type sends nothing before
    its clock goes on without it (10 unless given; 0 waits for its next event).

    A program that is not right raises :class:`Error`, with the place and what
    to write. Its :attr:`warnings` say what is allowed and looks wrong.
    """

    def __init__(self, vpl: str, *, live: bool = False, idle: float | None = None) -> None:
        if idle is not None and not live:
            raise ValueError("idle is for a program that goes by the clock: give live=True with it")
        self._engine = _Engine(vpl, (10.0 if idle is None else idle) if live else None)

    @property
    def warnings(self) -> list[str]:
        """What `varpulis check` would say of the program."""
        return self._engine.warnings

    @property
    def streams(self) -> list[str]:
        """The names of the program's streams."""
        return self._engine.streams

    def feed(self, event: Event, event_type: str | None = None) -> list[dict[str, Any]]:
        """Feed one event, and return the results that it gives.

        The event names its type in ``event_type`` (or ``type``) and its time in
        ``timestamp``, ``@timestamp`` or ``ts``, as text or as a ``datetime``;
        without a time, it is of now. ``event_type=`` gives the type of an event
        that names none.
        """
        return _results(self._engine.feed(_payload(event), event_type))

    def run(self, events: Iterable[Event], event_type: str | None = None) -> Iterator[dict[str, Any]]:
        """The results of all the events, as they come, then those of their end.

        ``events`` can be a file of JSON lines, opened as it is.
        """
        for event in events:
            if isinstance(event, (str, bytes)) and not event.strip():
                continue
            yield from self.feed(event, event_type)
        yield from self.end()

    def tick(self) -> list[dict[str, Any]]:
        """Tell a live program the time, and return the results that were due."""
        return _results(self._engine.tick())

    def end(self) -> list[dict[str, Any]]:
        """Say that no other event comes, and return the results that waited for one.

        What waits for a time that the events have not reached stays open.
        """
        return _results(self._engine.end())

    def snapshot(self) -> bytes:
        """The state of the program: its open windows, sequences and counts."""
        return self._engine.snapshot()

    def restore(self, state: bytes) -> None:
        """Take back the state that :meth:`snapshot` gave, of the same program."""
        self._engine.restore(state)

    def losses(self) -> dict[str, int]:
        """What the program had to leave out, by reason; 0 everywhere is the rule."""
        return dict(self._engine.losses())


def check(vpl: str) -> list[str]:
    """The warnings of a program; :class:`Error` when it would not load."""
    return Program(vpl).warnings


def _payload(event: Event) -> bytes:
    if isinstance(event, bytes):
        return event
    if isinstance(event, str):
        return event.encode()
    return json.dumps(event, default=_plain, ensure_ascii=False).encode()


def _plain(value: Any) -> Any:
    if isinstance(value, date):  # a datetime is one
        return value.isoformat()
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError(f"an event holds what JSON does, and dates: not {type(value).__name__}")


def _results(payloads: list[bytes]) -> list[dict[str, Any]]:
    return [json.loads(payload) for payload in payloads]
