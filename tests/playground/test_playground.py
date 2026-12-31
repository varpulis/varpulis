#!/usr/bin/env python3
"""The browser playground, driven in a headless Chromium.

For every example of examples/playground/examples.json: load the page, pick
the example, press Run, and compare what the page shows (its JSON view, its
table, its loss counters) with the example's `expect` and `losses`; then press each
control's "Try it" and compare with that control's `expect`; then copy the
share link, open it in a fresh page and check the same program, events and
detections come back. Also: a program with `.to()`s shows where each output
goes, a program that does not parse points at its line and column, and the
page raises no Content Security Policy violation. And the engine of the page
computes the numbers of digits.tsv, to the last bit, as the native one does
(crates/varpulis-engine-wasm/tests/digits.rs).

Usage: test_playground.py DIST_DIR [--report FILE]

DIST_DIR is what scripts/build-playground.sh produced. Chromium is the
Playwright one: $CHROMIUM if set, else the newest headless shell under
~/.cache/ms-playwright, else Playwright's default.
"""
import argparse
import glob
import json
import os
import re
import sys
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from itertools import groupby

from playwright.sync_api import sync_playwright

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
EXAMPLES = os.path.join(ROOT, "examples", "playground", "examples.json")
DIGITS = os.path.join(ROOT, "tests", "playground", "digits.tsv")
LOSSES = [
    "runs_dropped",
    "runs_evicted",
    "join_events_evicted",
    "and_events_evicted",
    "filters_without_value",
    "timer_periods_skipped",
    "calls_cut",
    "values_left_out",
    "outputs_without_topic",
    "statements_without_value",
    "times_unreadable",
    "late_events",
    "sequence_steps_out_of_order",
    "events_read_early",
    "closure_events_unasked",
    "late_runs_cut",
    "inputs_cut",
    "events_by_one_name",
]


# A program whose outputs go by three `.to()`s and by none, its events, and
# what the table's column of `.to()` shows for each output, in order. The
# second reading has no zone, so the third `.to()` has no topic for it.
SENT_VPL = """\
connector Bus = nats(url: "nats://localhost:4222")
connector Log = console()

stream Readings = Reading
    .to(Bus, topic: "readings")
    .to(Log)
    .to(Bus, topic: "alerts." + zone)
    .where(value > 100)
"""
SENT_EVENTS = """\
@0ms Reading { value: 5, zone: "eu" }
@1000ms Reading { value: 200 }
"""
SENT_TO = ["Bus · readings", "Log", "Bus · alerts.eu", "Bus · readings", "Log", ""]


class Handler(SimpleHTTPRequestHandler):
    """Serves DIST_DIR under /playground/, with the MIME types the deploy uses."""

    extensions_map = {
        **SimpleHTTPRequestHandler.extensions_map,
        ".wasm": "application/wasm",
        ".js": "text/javascript",
        ".css": "text/css",
        ".html": "text/html; charset=utf-8",
    }

    def translate_path(self, path):
        path = path.split("?", 1)[0].split("#", 1)[0]
        if path.startswith("/playground/"):
            path = path[len("/playground"):]
        elif path == "/playground":
            path = "/"
        else:
            path = "/__nothing_here__"
        return super().translate_path(path)

    def log_message(self, *args):
        pass


def chromium_path():
    if os.environ.get("CHROMIUM"):
        return os.environ["CHROMIUM"]
    pattern = os.path.expanduser("~/.cache/ms-playwright/chromium_headless_shell-*/chrome-*/*")
    found = [
        p for p in glob.glob(pattern)
        if os.path.basename(p) in ("chrome-headless-shell", "headless_shell") and os.access(p, os.X_OK)
    ]
    found.sort(key=lambda p: int(p.split("chromium_headless_shell-")[1].split("/")[0]))
    return found[-1] if found else None


def run_page(page):
    """Press Run and return what the page shows."""
    page.click("#run")
    page.wait_for_function("() => document.querySelector('.results').dataset.state !== 'idle'")
    state = page.eval_on_selector(".results", "e => e.dataset.state")
    shown = json.loads(page.text_content("#emits-json") or "[]") if state == "done" else None
    rows = page.locator("#emits tbody tr").count() if state == "done" else 0
    losses = {k: page.text_content(f"[data-loss={k}] dd") for k in LOSSES}
    notes = page.locator(".note .msg").all_text_contents()
    return state, shown, rows, losses, notes


def same(page_result, want, listed):
    """The page shows `want`, and the loss counters the manifest lists (0 for the rest)."""
    state, shown, rows, losses, _ = page_result
    listed = listed or {}
    return (
        state == "done"
        and shown == want
        and rows == len(want)
        and losses == {k: str(listed.get(k, 0)) for k in LOSSES}
    )


def digits(page):
    """Run the rows of digits.tsv in the page's engine. Returns how many there
    are, and what is wrong: a row whose expression gives another number than
    the table's, on an event or written with literals."""
    lines = [line.split("\t") for line in open(DIGITS, encoding="utf-8").read().splitlines()
             if not line.startswith("#")]
    rows = [(expression, x.split(" "), y, result) for expression, x, y, result in lines]
    streams, program, events, literals = {}, [], [], []
    for n, (expression, xs, y, result) in enumerate(rows):
        of_a_step = "b.x" in expression
        name = streams.get((expression, len(xs)))
        if name is None:
            name = streams[expression, len(xs)] = f"E{len(streams)}"
            if of_a_step:
                computes = (f"Start{name} as a\n    -> all {name} as b\n    -> End{name}\n"
                            f"    .emit(n: a.n, given: {expression})")
            elif len(xs) == 1:
                computes = f"{name}\n    .emit(n: n, given: {expression})"
            else:
                computes = (f"{name}\n    .window({len(xs)})\n"
                            f"    .aggregate(n: last(n), given: {expression})\n"
                            f"    .emit(n: n, given: given)")
            program.append(f"stream S{name} = {computes}\n")
        second = "" if y == "-" else f',"y":{y}'
        fed = [(name, f',"x":{x}{second}') for x in xs]
        if of_a_step:
            fed = [(f"Start{name}", ""), *fed, (f"End{name}", "")]
        events += [f'{{"event_type":"{event_type}","n":{n}{fields}}}\n' for event_type, fields in fed]
        if len(xs) == 1 and result not in ("none", "cut"):
            values = {"x": xs[0], "y": y}
            written = re.sub(r"\b[xy]\b", lambda m: f"({values[m[0]]})", expression)
            literals.append((expression, f"w{n}: {written}"))
    # An expression by itself: the fields of an `.emit()` share a budget.
    for i, (_, fields) in enumerate(groupby(literals, key=lambda literal: literal[0])):
        fields = [field for _, field in fields]
        for j in range(0, len(fields), 100):
            program.append(f"stream W{i}_{j} = Start\n    .emit({', '.join(fields[j:j + 100])})\n")
    events.append('{"event_type":"Start"}\n')
    out = json.loads(page.evaluate(
        "async ([vpl, events]) => {"
        "  const engine = await import('/playground/pkg/varpulis_engine_wasm.js');"
        "  await engine.default();"
        "  return engine.simulate(vpl, events);"
        "}", ["".join(program), "".join(events)]))
    if not out["ok"]:
        return len(rows), [str([note for note in out["notes"] if note["severity"] == "error"])]
    on_events = {emit["n"]: emit.get("given") for emit in out["emits"] if "n" in emit}
    written = {name: value for emit in out["emits"] if "n" not in emit for name, value in emit.items()}
    wrong = []
    for n, (expression, xs, y, result) in enumerate(rows):
        # `repr` tells -0.0 from 0.0 and 8.0 from 8, and each float from the next.
        expected = {"none": None, "cut": "cut"}[result] if result in ("none", "cut") else json.loads(result)
        ways = {"on an event": on_events.get(n, "cut")}
        if len(xs) == 1 and result not in ("none", "cut"):
            ways["written"] = written.get(f"w{n}")
        for way, given in ways.items():
            if repr(given) != repr(expected):
                wrong.append(f"{expression} for {' '.join(xs)}, {y}, {way}: {given!r}, not {expected!r}")
    return len(rows), wrong


def describe(want):
    if not want:
        return "nothing"
    return ", ".join(f"{e['event_type']}@{e['timestamp'][11:].rstrip('Z')}" for e in want)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dist")
    ap.add_argument("--report")
    args = ap.parse_args()

    manifest = json.load(open(EXAMPLES, encoding="utf-8"))
    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=os.path.abspath(args.dist)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}/playground/"

    failures, rows = [], []
    csp = []
    with sync_playwright() as p:
        exe = chromium_path()
        browser = p.chromium.launch(**({"executable_path": exe} if exe else {}))
        ctx = browser.new_context()
        page = ctx.new_page()
        page.on("console", lambda m: m.type == "error" and "Content Security Policy" in m.text and csp.append(m.text))
        page.on("pageerror", lambda e: failures.append(f"page error: {e}"))
        page.goto(base)
        page.wait_for_selector("body[data-ready=true]", timeout=30000)

        for ex in manifest:
            id_ = ex["id"]
            page.select_option("#example", id_)
            got = run_page(page)
            ok = same(got, ex["expect"], ex.get("losses"))
            if not ok:
                failures.append(f"{id_}: expected {ex['expect']}\n  page showed {got}")
            controls = []
            for i, c in enumerate(ex["controls"]):
                page.click("#reset")
                before = page.input_value("#events" if c["file"] == "events" else "#vpl")
                page.click(f"[data-control='{i}']")
                page.wait_for_function("() => document.querySelector('.results').dataset.state !== 'idle'")
                after = page.input_value("#events" if c["file"] == "events" else "#vpl")
                state = page.eval_on_selector(".results", "e => e.dataset.state")
                shown = json.loads(page.text_content("#emits-json") or "[]")
                nrows = page.locator("#emits tbody tr").count()
                cok = state == "done" and before != after and shown == c["expect"] and nrows == len(c["expect"])
                if not cok:
                    failures.append(f"{id_} ({c['what']}): expected {c['expect']}\n  page showed {state} {shown}")
                controls.append((c["what"], describe(c["expect"]), describe(shown), cok))

            # Share: the link alone brings back the program, the events and
            # the detections, in a page that never saw them.
            page.click("#reset")
            page.click("#share")
            page.wait_for_function("() => location.hash.startsWith('#z=') || location.hash.startsWith('#u=')")
            link = page.url
            other = ctx.new_page()
            other.on("pageerror", lambda e: failures.append(f"page error (shared): {e}"))
            other.goto(link)
            other.wait_for_selector("body[data-ready=true]", timeout=30000)
            sok = (
                other.input_value("#vpl") == page.input_value("#vpl")
                and other.input_value("#events") == page.input_value("#events")
                and other.input_value("#example") == "__shared__"
                and same(run_page(other), ex["expect"], ex.get("losses"))
            )
            other.close()
            if not sok:
                failures.append(f"{id_}: the share link did not round-trip ({len(link)} chars)")
            rows.append((id_, describe(ex["expect"]), describe(got[1] or []), ok, controls, sok, len(link)))

        # Where each output goes: a last column, `.to()`, which the examples
        # do not have, since none of their outputs goes by one.
        columns = page.locator("#emits thead th")
        page.select_option("#example", manifest[0]["id"])
        run_page(page)
        if ".to()" in columns.all_text_contents():
            failures.append(f"a column `.to()` for {manifest[0]['id']}, which has none")
        for tab, field, text in [("program", "#vpl", SENT_VPL), ("events", "#events", SENT_EVENTS)]:
            page.click(f"#tab-{tab}")
            page.fill(field, text)
        state, shown, _, losses, notes = run_page(page)
        head = columns.all_text_contents()
        sent = page.locator("#emits tbody tr td:last-child").all_text_contents()
        lost = {k: n for k, n in losses.items() if n != "0"}
        if state != "done" or head[-1:] != [".to()"] or sent != SENT_TO or lost != {"outputs_without_topic": "1"}:
            failures.append(
                f"where the outputs go: expected {SENT_TO}\n  page showed {state} {head} {sent}, "
                f"lost {lost}, {notes}, {shown}")

        # A program that does not parse says where.
        page.select_option("#example", manifest[0]["id"])
        page.click("#tab-program")
        page.fill("#vpl", "event T:\n    x: int\n\nstream S = T .where(x > )\n")
        state, _, _, losses, notes = run_page(page)
        line = page.get_attribute(".note.error", "data-line")
        col = page.get_attribute(".note.error", "data-column")
        if state != "error" or not line or not col:
            failures.append(f"a parse error shows no line:column (state {state}, notes {notes})")
        else:
            page.click(".note.error button")
            caret = page.text_content("#caret-pos")
            if f"Line {line}," not in caret:
                failures.append(f"'Show line {line}' put the caret on {caret}")
        parse_case = f"line {line}, column {col}: {notes[0] if notes else ''}"

        computed, wrong = digits(page)
        if wrong:
            failures.append(f"digits.tsv: {len(wrong)} wrong of {computed} rows\n  " + "\n  ".join(wrong[:40]))

        # The counters show even at zero, and before a run.
        page.select_option("#example", manifest[1]["id"])
        zeros = [page.text_content(f"[data-loss={k}] dd") for k in LOSSES]
        if zeros != ["–"] * len(LOSSES):
            failures.append(f"loss counters before a run: {zeros}")
        browser.close()
    server.shutdown()

    failures += [f"CSP: {m}" for m in csp]

    lines = ["| Example | Expected | Observed in the page | Controls (expected / observed) | Share | Result |",
             "|---|---|---|---|---|---|"]
    for id_, exp, obs, ok, controls, sok, n in rows:
        ctl = "<br>".join(f"{w}: {e} / {o} {'ok' if c else 'FAIL'}" for w, e, o, c in controls)
        all_ok = ok and sok and all(c for *_, c in controls)
        lines.append(f"| {id_} | {exp} | {obs} | {ctl} | {'ok' if sok else 'FAIL'} ({n} chars) | {'pass' if all_ok else 'FAIL'} |")
    lines.append("")
    lines.append(f"Outputs by `.to()`: {', '.join(to or 'none' for to in sent)}")
    lines.append("")
    lines.append(f"Parse error shown at {parse_case}")
    lines.append("")
    lines.append(f"Numbers of digits.tsv computed in the page: {computed}, {len(wrong)} of them otherwise")
    report = "\n".join(lines)
    print(report)
    if args.report:
        open(args.report, "w", encoding="utf-8").write(report + "\n")
    if failures:
        print("\nFAILURES:\n" + "\n\n".join(failures), file=sys.stderr)
        return 1
    print(f"\n{len(rows)} examples, all pass in the browser.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
