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

import codecs
import json
from collections.abc import Iterable, Iterator, Mapping
from datetime import date, datetime
from typing import Any, Union

from ._varpulis import Engine as _Engine
from ._varpulis import Error, __version__

__all__ = ["Error", "Program", "check", "__version__"]

#: An event: a mapping of its fields, or the text of a JSON object.
Event = Union[Mapping[str, Any], str, bytes]

#: The fields an event's time is read from, in the engine's order.
_TIME_FIELDS = ("@timestamp", "timestamp", "ts", "UtcTime", "TimeCreated")

_BOM = codecs.BOM_UTF8


class Program:
    """A VPL program with its running state: the events come in, the results come out.

    The time of a program is that of its events: a log of last week gives the
    alerts it would have given last week. With ``live=True`` it goes by the
    clock of the machine: call :meth:`tick` while no event comes, so that what
    waits for an absence or for the end of a window does not wait for the next
    event. ``idle`` is then how many seconds an event type sends nothing before
    its clock goes on without it (10 unless given; 0 waits for its next event).

    What ``.log()`` and ``.alert()`` write, and the engine's own warnings, go
    to the ``logging`` logger ``varpulis``. ``.print()`` writes on the standard
    error of the process, past ``sys.stderr``.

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

        The event names its type in ``event_type``. ``event_type=`` gives the
        type of an event that has no such field, whatever its ``type`` says;
        without it, the event is read as a line of a file, by its ``type`` or
        its ``EventID`` and ``Channel``.

        Its time is in ``timestamp`` or ``@timestamp``, as RFC 3339 text or as a
        ``datetime`` with a time zone (``timestamp`` takes milliseconds since
        1970 too), or in ``ts``, in milliseconds since 1970. A ``datetime``
        without a time zone, or a ``date``, raises :class:`Error`: no time zone
        is guessed. Without a time, an event is at the time of the last one that
        gave one, and at the machine's while none has; in a live program it is
        of now.
        """
        return _results(self._engine.feed(_payload(event), event_type))

    def run(self, events: Iterable[Event], event_type: str | None = None) -> Iterator[dict[str, Any]]:
        """The results of all the events, as they come, then those of their end.

        ``events`` can be a file of JSON lines, opened as it is. An event that
        cannot be read raises :class:`Error` with its number, from 1: the number
        of its line in a file.
        """
        for number, event in enumerate(events, 1):
            if isinstance(event, (str, bytes)):
                if number == 1:
                    event = event.removeprefix(_BOM if isinstance(event, bytes) else _BOM.decode())
                if not event.strip():
                    continue
            try:
                results = self.feed(event, event_type)
            except Error as error:
                raise Error(f"event {number}: {error}") from error
            yield from results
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
    if isinstance(event, Mapping):
        _check_time(event)
    return json.dumps(event, default=_plain, ensure_ascii=False).encode()


def _check_time(event: Mapping[str, Any]) -> None:
    """Refuse a time that does not say when: the first time field decides."""
    for name in _TIME_FIELDS:
        value = event.get(name)
        if value is None:
            continue
        if not isinstance(value, date):
            return  # the engine reads it, or counts it as unreadable
        if name == "ts":
            raise Error(
                "ts is a whole number of milliseconds since 1970: "
                "a datetime, with its time zone, goes in timestamp"
            )
        if not isinstance(value, datetime):
            raise Error(f"{name} is a date, which has no time of day: give a datetime with a time zone")
        if value.utcoffset() is None:
            raise Error(
                f"{name} is a datetime without a time zone: give t.replace(tzinfo=timezone.utc) "
                "if it is in UTC, or t.astimezone() if it is in local time"
            )
        return


def _plain(value: Any) -> Any:
    if isinstance(value, date):  # a datetime is one
        return value.isoformat()
    if isinstance(value, Mapping):
        return dict(value)
    raise TypeError(f"an event holds what JSON does, and dates: not {type(value).__name__}")


def _results(payloads: list[bytes]) -> list[dict[str, Any]]:
    return [json.loads(payload) for payload in payloads]
