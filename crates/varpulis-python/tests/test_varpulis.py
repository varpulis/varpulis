"""The package as a program uses it. Run against the one that is installed:

    python -m unittest discover crates/varpulis-python/tests
"""

import doctest
import json
import pathlib
import re
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone

import varpulis

PAIR = """
stream Pair = A as a -> B where k == a.k as b
    .within(1m)
    .emit(k: a.k, a: a.n, b: b.n)
"""
NOON = datetime(2026, 12, 27, 12, tzinfo=timezone.utc)


def event(kind, second, **fields):
    return {"event_type": kind, "timestamp": NOON + timedelta(seconds=second), **fields}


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

    def test_what_the_pages_show(self):
        self.assertEqual(doctest.testmod(varpulis).failed, 0)
        readme = pathlib.Path(__file__).parent.parent / "README.md"
        examples = re.findall(r"^```python\n(.*?)^```", readme.read_text(encoding="utf-8"), re.M | re.S)
        self.assertGreater(len(examples), 1)
        test = doctest.DocTestParser().get_doctest("\n".join(examples), {}, "README.md", str(readme), 0)
        self.assertEqual(doctest.DocTestRunner().run(test).failed, 0)


if __name__ == "__main__":
    unittest.main()
