"""The package as a program uses it. Run against the one that is installed:

    python -m unittest discover crates/varpulis-python/tests
"""

import collections.abc
import contextlib
import doctest
import io
import json
import logging
import os
import pathlib
import re
import sys
import tempfile
import threading
import time
import unittest
from datetime import date, datetime, timedelta, timezone

import varpulis

PAIR = """
stream Pair = A as a -> B where k == a.k as b
    .within(1m)
    .emit(k: a.k, a: a.n, b: b.n)
"""
NOON = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)


def event(kind, second, **fields):
    return {"event_type": kind, "timestamp": NOON + timedelta(seconds=second), **fields}


def at(second):
    """The text of a time, for an event written as JSON has it."""
    return (NOON + timedelta(seconds=second)).isoformat()


class Fields(collections.abc.Mapping):
    """A mapping that is not a dict."""

    def __init__(self, **fields):
        self.fields = fields

    def __getitem__(self, name):
        return self.fields[name]

    def __iter__(self):
        return iter(self.fields)

    def __len__(self):
        return len(self.fields)


class Calls(logging.Handler):
    """A handler that does `work` for each line."""

    def __init__(self, work):
        super().__init__()
        self.work = work

    # Not `emit`: `handle` holds the handler's lock around it, and the exit of
    # the interpreter waits for that lock.
    def handle(self, record):
        self.work(record)


@contextlib.contextmanager
def handled(work):
    logger = logging.getLogger("varpulis")
    handler = Calls(work)
    level, propagate = logger.level, logger.propagate
    logger.addHandler(handler)
    logger.setLevel(1)
    logger.propagate = False
    try:
        yield
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
        logger.propagate = propagate


LOGGED = 'stream S = A.log(level: "info", message: "seen").emit(v: v)'


class ProgramTest(unittest.TestCase):
    def test_a_match_is_given_as_its_fields(self):
        program = varpulis.Program(PAIR)
        self.assertEqual(program.streams, ["Pair"])
        self.assertEqual(program.feed(event("A", 0, k="x", n=1)), [])
        self.assertEqual(program.feed(event("B", 1, k="y", n=2)), [])
        self.assertEqual(
            program.feed(event("B", 2.5, k="x", n=3)),
            [{"event_type": "Pair", "timestamp": "2026-12-27T12:00:02.500Z", "k": "x", "a": 1, "b": 3}],
        )

    def test_an_event_is_a_mapping_or_json(self):
        events = [event("A", 0, k="é", n=1), event("B", 1, k="é", n=2)]
        text = [json.dumps(e, default=datetime.isoformat) for e in events]
        given = [
            list(varpulis.Program(PAIR).run(form))
            for form in (events, text, [t.encode() for t in text], ["\n", *text, b" \n"])
        ]
        self.assertEqual(given[0][0]["k"], "é")
        self.assertEqual(given, [given[0]] * 4)

    def test_values_keep_their_types(self):
        fields = {"i": 1, "f": 1.5, "t": True, "s": "a", "n": None, "l": [1, [2]], "m": {"a": {"b": 1}}}
        program = varpulis.Program("stream S = A.emit(i: i, f: f, t: t, s: s, n: n, l: l, m: m)")
        (given,) = program.feed(event("A", 0, **fields))
        self.assertEqual({name: given[name] for name in fields}, fields)

    def test_the_type_of_an_event_that_names_none(self):
        program = varpulis.Program(PAIR)
        nameless = {"timestamp": NOON, "k": "x", "n": 1}
        with self.assertRaises(varpulis.Error):
            program.feed(nameless)
        self.assertEqual(program.feed(nameless, "A"), [])
        self.assertEqual(len(program.feed(nameless, event_type="B")), 1)

    def test_a_windows_event_is_read_by_the_name_of_its_log(self):
        program = varpulis.Program("stream S = WindowsSecurity.emit(id: EventID)")
        given = program.feed({"EventID": 5145, "Channel": "security"})
        self.assertEqual([r["id"] for r in given], [5145])

    def test_a_refusal_says_where(self):
        for load in (varpulis.Program, varpulis.check):
            with self.assertRaisesRegex(varpulis.Error, r"^3:\d+: error\[E055\]"):
                load("stream S = A as a -> B as b\n    .within(1m)\n    .emit(x: c.x)\n")
        self.assertTrue(issubclass(varpulis.Error, ValueError))
        self.assertEqual(varpulis.check(PAIR), [])

    def test_what_cannot_be_an_event(self):
        program = varpulis.Program(PAIR)
        for wrong in ("{", b"\xff", "[1]", {"event_type": "A", "x": float("nan")}):
            with self.assertRaises(varpulis.Error, msg=wrong):
                program.feed(wrong)
        with self.assertRaisesRegex(TypeError, "not set"):
            program.feed({"event_type": "A", "x": {1}})
        self.assertEqual(program.feed(event("A", 0, k=1, n=1)), [])
        self.assertEqual(len(program.feed(event("B", 1, k=1, n=1))), 1)

    def test_the_end_gives_what_waited_for_an_event(self):
        program = varpulis.Program("stream N = A.window(3).aggregate(n: count()).emit(n: n)")
        given = [r["n"] for r in program.run(event("A", i, v=i) for i in range(6))]
        self.assertEqual(given, [3, 3])
        last = varpulis.Program("stream N = A.window(1m).aggregate(n: count()).emit(n: n)")
        self.assertEqual([r["n"] for r in last.run([event("A", 0), event("A", 1)])], [2])

    def test_a_state_goes_from_one_program_to_the_next(self):
        before = varpulis.Program(PAIR)
        before.feed(event("A", 0, k="x", n=1))
        state = before.snapshot()
        self.assertIsInstance(state, bytes)
        after = varpulis.Program(PAIR)
        after.restore(state)
        self.assertEqual([r["a"] for r in after.feed(event("B", 1, k="x", n=2))], [1])
        with self.assertRaises(varpulis.Error):
            varpulis.Program("stream S = A.emit(x: x)").restore(state)
        with self.assertRaises(varpulis.Error):
            after.restore(b"nothing")

    def test_a_timer_goes_by_the_events(self):
        program = varpulis.Program("stream Beat = timer(10s).emit(beat: true)")
        given = [len(program.feed(event("A", second))) for second in (0, 9, 11, 21)]
        self.assertEqual(given, [0, 0, 1, 1])
        with self.assertRaisesRegex(varpulis.Error, "live=True"):
            program.tick()

    def test_a_live_program_goes_by_the_clock(self):
        alone = "pattern Alone = A as a -> NOT B within 300ms\nstream S = Alone.emit(n: a.n)"
        program = varpulis.Program(alone, live=True, idle=0.2)
        self.assertEqual(program.feed({"event_type": "A", "n": 1}), [])
        self.assertEqual(program.tick(), [])
        given, until = [], time.monotonic() + 30
        while not given and time.monotonic() < until:
            time.sleep(0.05)
            given = program.tick()
        self.assertEqual([r["n"] for r in given], [1])
        for idle in (-1, float("nan")):
            with self.assertRaisesRegex(ValueError, "idle"):
                varpulis.Program(alone, live=True, idle=idle)
        with self.assertRaisesRegex(ValueError, "live=True"):
            varpulis.Program(alone, idle=5)

    def test_what_is_left_out_is_counted(self):
        program = varpulis.Program(PAIR)
        self.assertEqual(set(program.losses().values()), {0})
        program.feed({"event_type": "A", "timestamp": "yesterday", "k": 1, "n": 1})
        self.assertEqual({k for k, n in program.losses().items() if n}, {"times_unreadable"})

    def test_threads_share_a_program(self):
        program = varpulis.Program("stream S = A.emit(v: v)")
        given = []

        def feed(first):
            for v in range(first, first + 500):
                given.extend(program.feed({"event_type": "A", "v": v}))

        threads = [threading.Thread(target=feed, args=(500 * i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sorted(r["v"] for r in given), list(range(2000)))

    def test_a_time_without_a_time_zone_is_refused(self):
        program = varpulis.Program(PAIR)
        naive = datetime(2026, 12, 27, 12)
        for name in ("@timestamp", "timestamp", "UtcTime", "TimeCreated"):
            for value, why in ((naive, "without a time zone"), (date(2026, 12, 27), "a date")):
                for form in (dict, lambda f: Fields(**f)):
                    fields = form({"event_type": "A", name: value, "k": 1, "n": 1})
                    with self.assertRaisesRegex(varpulis.Error, f"^{name} is .*{why}"):
                        program.feed(fields)
        for value in (naive, NOON, date(2026, 12, 27)):
            with self.assertRaisesRegex(varpulis.Error, "^ts is a whole number of milliseconds.*timestamp"):
                program.feed({"event_type": "A", "ts": value, "k": 1, "n": 1})
        # The first field that is there decides, and None is not there.
        with self.assertRaisesRegex(varpulis.Error, "^timestamp is"):
            program.feed({"event_type": "A", "@timestamp": None, "timestamp": naive, "k": 1})
        self.assertEqual(program.feed({"event_type": "A", "timestamp": at(0), "ts": naive, "k": 2, "n": 1}), [])
        # Elsewhere a datetime is its text.
        other = varpulis.Program("stream S = A.emit(seen: seen, day: day)")
        (given,) = other.feed({"event_type": "A", "seen": naive, "day": date(2026, 1, 2)})
        self.assertEqual((given["seen"], given["day"]), ("2026-12-27T12:00:00", "2026-01-02"))

    def test_an_aware_datetime_is_read_as_its_text(self):
        for name in ("timestamp", "@timestamp"):
            given = [
                list(
                    varpulis.Program(PAIR).run(
                        [
                            {"event_type": "A", name: form(0), "k": 1, "n": 1},
                            {"event_type": "B", name: form(30), "k": 1, "n": 2},
                            {"event_type": "A", name: form(100), "k": 1, "n": 3},
                            {"event_type": "B", name: form(200), "k": 1, "n": 4},
                        ]
                    )
                )
                for form in (lambda s: NOON + timedelta(seconds=s), at)
            ]
            self.assertEqual(given[0], given[1])
            self.assertEqual([(r["a"], r["b"]) for r in given[0]], [(1, 2)])
            self.assertEqual(given[0][0]["timestamp"], "2026-12-27T12:00:30Z")

    def test_an_event_without_a_time_is_at_the_last_one_given(self):
        # What `varpulis simulate` gives on the same lines.
        def a(n, second=None):
            return {"event_type": "A", "k": 1, "n": n, **({} if second is None else {"timestamp": at(second)})}

        def b(n, second=None):
            return {**a(n, second), "event_type": "B"}

        def matches(*events):
            results = varpulis.Program(PAIR).run(events)
            return [(r["timestamp"][11:19], r["a"], r["b"]) for r in results]

        self.assertEqual(matches(a(1, 0), b(2), b(3, 30)), [("12:00:00", 1, 2)])
        self.assertEqual(matches(a(1, 0), a(2, 300), b(3), a(4, 600)), [("12:05:00", 2, 3)])
        count = varpulis.Program("stream N = A.window(1m).aggregate(n: count()).emit(n: n)")
        self.assertEqual([r["n"] for r in count.run([a(1, 0), a(2), a(3, 120)])], [2, 1])

    def test_events_that_give_no_time_are_of_now(self):
        program = varpulis.Program("stream S = A.emit(n: n)")
        before = datetime.now(timezone.utc) - timedelta(seconds=1)
        for n in (1, 2):
            (given,) = program.feed({"event_type": "A", "n": n})
            stamped = datetime.fromisoformat(given["timestamp"][:19] + "+00:00")
            self.assertTrue(before - timedelta(seconds=1) <= stamped <= datetime.now(timezone.utc))

    def test_a_restored_program_starts_from_the_machine_s_time(self):
        program = varpulis.Program(PAIR)
        state = program.snapshot()
        program.feed(event("A", 0, k=1, n=1))
        program.restore(state)
        program.feed({"event_type": "A", "k": 1, "n": 2})
        self.assertEqual(program.feed(event("B", 1, k=1, n=3)), [])

    def test_a_line_that_cannot_be_read_takes_no_result_of_a_timer(self):
        program = varpulis.Program("stream Beat = timer(200ms).emit(beat: true)", live=True)
        self.assertEqual(program.tick(), [])
        time.sleep(0.5)
        with self.assertRaises(varpulis.Error):
            program.feed("{bad")
        self.assertTrue(program.tick())

    def test_the_type_given_is_for_an_event_without_event_type(self):
        program = varpulis.Program("stream S = A.emit(n: n)")
        line = {"type": "B", "n": 1}
        self.assertEqual(program.feed(line), [])
        self.assertEqual([r["n"] for r in program.feed(line, "A")], [1])
        self.assertEqual(program.feed({**line, "event_type": "B"}, "A"), [])
        self.assertEqual([r["n"] for r in program.run([line, {"n": 2}], event_type="A")], [1, 2])

    def test_any_mapping_is_an_event(self):
        program = varpulis.Program("stream S = A.emit(m: m)")
        (given,) = program.feed(Fields(event_type="A", timestamp=NOON, m=Fields(a=Fields(b=1))))
        self.assertEqual(given["m"], {"a": {"b": 1}})

    def test_what_a_program_logs_goes_to_logging(self):
        steps = "".join(
            f'.log(level: "{level}", message: "at {level}")'
            for level in ("error", "warn", "info", "debug", "trace")
        )
        program = varpulis.Program(f'stream S = A{steps}.alert(message: "v is {{v}}").emit(v: v)')
        with self.assertLogs("varpulis", level=1) as logs:
            self.assertEqual(len(program.feed(event("A", 0, v=7))), 1)
        self.assertEqual([r.levelno for r in logs.records], [40, 30, 20, 10, 5, 20])
        lines = [r.getMessage() for r in logs.records]
        for line, level in zip(lines, ("error", "warn", "info", "debug", "trace")):
            self.assertRegex(line, f"^at {level} stream=S data=")
        self.assertEqual(lines[-1], "Alert: v is 7 stream=S")

    def test_a_handler_may_call_the_program(self):
        program = varpulis.Program(LOGGED)
        seen, given = [], []
        with handled(lambda record: seen.append(program.losses())):
            thread = threading.Thread(target=lambda: given.extend(program.feed(event("A", 0, v=1))), daemon=True)
            thread.start()
            thread.join(30)
        self.assertFalse(thread.is_alive(), "the program is held while it logs")
        self.assertEqual((len(seen), len(given)), (1, 1))

    def test_a_handler_that_raises_costs_no_result(self):
        program = varpulis.Program(LOGGED)

        def fail(record):
            raise RuntimeError("no room for the line")

        raised = []
        hook, sys.unraisablehook = sys.unraisablehook, lambda u: raised.append(u.exc_type)
        try:
            with handled(fail):
                self.assertEqual(len(program.feed(event("A", 0, v=1))), 1)
        finally:
            sys.unraisablehook = hook
        self.assertEqual(raised, [RuntimeError])

    def test_run_says_which_event_it_cannot_read(self):
        lines = [json.dumps({"event_type": "A", "v": v}) + "\n" for v in (1, 2)]
        program = varpulis.Program("stream S = A.emit(v: v)")
        bom = "\N{ZERO WIDTH NO-BREAK SPACE}"
        for file in (
            io.StringIO(bom + "".join(lines)),
            io.BytesIO((bom + "".join(lines)).encode()),
            io.StringIO(bom + "\n" + "".join(lines)),
        ):
            self.assertEqual([r["v"] for r in program.run(file)], [1, 2])
        results = program.run([lines[0], "\n", "{bad\n", lines[1]])
        self.assertEqual(next(results)["v"], 1)
        with self.assertRaisesRegex(varpulis.Error, "^event 3: "):
            next(results)

    def test_what_the_pages_show(self):
        self.assertEqual(doctest.testmod(varpulis).failed, 0)
        readme = pathlib.Path(__file__).parent.parent / "README.md"
        page = readme.read_text(encoding="utf-8")
        blocks = re.findall(r"^```(\w*)\n(.*?)^```", page, re.M | re.S)
        self.assertGreater(len(blocks), 3)
        self.assertEqual({language for language, _ in blocks}, {"python"}, "every block runs")
        examples = "\n".join(block for _, block in blocks)
        test = doctest.DocTestParser().get_doctest(examples, {}, "README.md", str(readme), 0)
        # The file of the page's "A log file", beside the program that reads it.
        lines = [
            {"event_type": "Login", "timestamp": f"2026-12-27T10:00:{second}Z", "user": user, "ip": ip, "ok": ok}
            for second, user, ip, ok in (
                ("00", "alice", "10.0.0.9", False),
                ("10", "bob", "10.0.0.4", True),
                ("40", "alice", "10.0.0.9", True),
            )
        ]
        here = os.getcwd()
        with tempfile.TemporaryDirectory() as folder:
            pathlib.Path(folder, "events.jsonl").write_text(
                "".join(json.dumps(line) + "\n" for line in lines), encoding="utf-8"
            )
            os.chdir(folder)
            try:
                self.assertEqual(doctest.DocTestRunner().run(test).failed, 0)
            finally:
                os.chdir(here)

if __name__ == "__main__":
    unittest.main()
