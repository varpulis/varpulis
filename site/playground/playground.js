// The Varpulis playground: the engine compiled to WebAssembly, run in the
// page. `simulate(vpl, events)` is the run `varpulis simulate` makes (event
// time, every event in order, then the end of input); see
// crates/varpulis-engine-wasm/src/simulate.rs.
import * as firstEngine from "./pkg/varpulis_engine_wasm.js";
import EXAMPLES from "./examples.js";

// The engine's module, and how many instances the page has started. A
// trap (a panic, a RangeError when the JavaScript stack runs out) leaves an
// instance unusable; the page then starts a fresh one from a fresh copy of
// the module, which comes with its own memory.
let engine = firstEngine;
let instances = 0;
async function startEngine() {
  if (instances > 0) {
    const url = new URL(import.meta.resolve("./pkg/varpulis_engine_wasm.js"));
    url.searchParams.set("instance", String(instances));
    engine = await import(url.href);
  }
  instances += 1;
  await engine.default();
}

const $ = (id) => document.getElementById(id);
const el = (tag, attrs = {}, ...kids) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") n.className = v;
    else if (k === "text") n.textContent = v;
    else n.setAttribute(k, v);
  }
  for (const k of kids) n.append(k);
  return n;
};

const ui = {
  example: $("example"), desc: $("example-desc"),
  vpl: $("vpl"), events: $("events"),
  run: $("run"), share: $("share"), reset: $("reset"), shareStatus: $("share-status"),
  tries: $("tries"), triesList: $("tries-list"),
  results: document.querySelector(".results"),
  summary: $("summary"), notes: $("notes"),
  detections: $("detections"), table: $("emits"), json: $("emits-json"),
  losses: $("losses"), caret: $("caret-pos"),
};

const LOSSES = [
  ["runs_dropped", "Pattern runs not opened, or let go of too early (run cap reached)"],
  ["runs_evicted", "Pattern runs evicted early"],
  ["join_events_evicted", "Events a join let go of early"],
  ["and_events_evicted", "Events that waited in an 'and', let go of early"],
  ["filters_without_value", "Events a filter could not judge"],
  ["timer_periods_skipped", "Timer periods skipped"],
  ["calls_cut", "Evaluations and matches cut (calls too deep, budget spent)"],
  ["values_left_out", "Values left out (no value to emit or aggregate)"],
  ["outputs_without_topic", "Outputs not given (their topic had no value)"],
  ["statements_without_value", "Statements without a value (if, while, for, :=, var)"],
  ["times_unreadable", "Events with no usable time"],
  ["late_events", "Late events dropped"],
  ["sequence_steps_out_of_order", "Sequence steps out of order"],
  ["events_read_early", "Events read before what was due before them"],
  ["closure_events_unasked", "Events past the twenty that a closure lists, which wait for nothing"],
  ["late_runs_cut", "Late pattern runs cut short: a match may be missing"],
  ["inputs_cut", "Events cut to the limits of an input"],
  ["events_by_one_name", "Windows events that streams read by two names, which came under one"],
];
const SHARED = "__shared__";
let current = null; // the example on screen, or null for a shared program

// ---------------------------------------------------------------- tabs

const tabs = { program: $("tab-program"), events: $("tab-events") };
function showTab(name, focus = false) {
  for (const [k, tab] of Object.entries(tabs)) {
    const on = k === name;
    tab.setAttribute("aria-selected", String(on));
    tab.tabIndex = on ? 0 : -1;
    $(tab.getAttribute("aria-controls")).hidden = !on;
  }
  if (focus) tabs[name].focus();
  showCaret();
}
for (const [name, tab] of Object.entries(tabs)) {
  tab.addEventListener("click", () => showTab(name));
  tab.addEventListener("keydown", (e) => {
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      e.preventDefault();
      showTab(name === "program" ? "events" : "program", true);
    }
  });
}
const editorOf = (file) => (file === "events" ? ui.events : ui.vpl);
const visibleEditor = () => (ui.vpl.closest("[role=tabpanel]").hidden ? ui.events : ui.vpl);

function showCaret() {
  const ta = visibleEditor();
  const before = ta.value.slice(0, ta.selectionStart);
  const line = before.split("\n").length;
  const col = before.length - before.lastIndexOf("\n");
  ui.caret.textContent = `Line ${line}, column ${col}`;
}
for (const ta of [ui.vpl, ui.events]) {
  for (const ev of ["keyup", "click", "input", "focus"]) ta.addEventListener(ev, showCaret);
  // Tab indents, as VPL is indented; Escape then Tab leaves the editor.
  let escaped = false;
  ta.addEventListener("keydown", (e) => {
    if (e.key === "Escape") { escaped = true; return; }
    if (e.key === "Tab" && !e.shiftKey && !escaped) {
      e.preventDefault();
      ta.setRangeText("    ", ta.selectionStart, ta.selectionEnd, "end");
    }
    if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); run(); }
    if (e.key !== "Escape") escaped = false;
  });
  ta.addEventListener("input", () => { ui.shareStatus.textContent = ""; });
}

// Put the caret on `line`:`column` of `file`, and select the line.
function goTo(file, line, column) {
  showTab(file === "events" ? "events" : "program");
  const ta = editorOf(file);
  const lines = ta.value.split("\n");
  const l = Math.min(Math.max(line, 1), lines.length);
  let start = 0;
  for (let i = 0; i < l - 1; i++) start += lines[i].length + 1;
  const end = start + lines[l - 1].length;
  ta.focus();
  ta.setSelectionRange(column ? Math.min(start + column - 1, end) : start, end);
  const lh = parseFloat(getComputedStyle(ta).lineHeight) || 22;
  ta.scrollTop = Math.max(0, (l - 4) * lh);
  showCaret();
}

// ---------------------------------------------------------------- examples

function fillPicker() {
  const groups = new Map();
  for (const ex of EXAMPLES) {
    if (!groups.has(ex.category)) groups.set(ex.category, el("optgroup", { label: ex.category }));
    groups.get(ex.category).append(el("option", { value: ex.id, text: ex.name }));
  }
  for (const g of groups.values()) ui.example.append(g);
}

// A new text starts at its first line, caret included.
function atStart() {
  for (const ta of [ui.vpl, ui.events]) { ta.setSelectionRange(0, 0); ta.scrollTop = 0; }
  showCaret();
}

// After a run, the results are what to look at: bring them into view when
// they are below the fold.
function revealResults() {
  const top = ui.results.getBoundingClientRect().top;
  if (top > window.innerHeight - 120) {
    const smooth = !matchMedia("(prefers-reduced-motion: reduce)").matches;
    ui.results.scrollIntoView({ block: "start", behavior: smooth ? "smooth" : "auto" });
  }
}

function loadExample(id) {
  const ex = EXAMPLES.find((e) => e.id === id) || EXAMPLES[0];
  current = ex;
  ui.example.value = ex.id;
  const shared = ui.example.querySelector(`option[value="${SHARED}"]`);
  if (shared) shared.remove();
  ui.desc.textContent = ex.description;
  ui.vpl.value = ex.vpl;
  ui.events.value = ex.events;
  atStart();
  ui.reset.hidden = false;
  renderTries();
  clearResults();
}

function loadShared(vpl, events, from) {
  const ex = EXAMPLES.find((e) => e.id === from);
  current = null;
  let opt = ui.example.querySelector(`option[value="${SHARED}"]`);
  if (!opt) {
    opt = el("option", { value: SHARED, text: "Shared program" });
    ui.example.prepend(opt);
  }
  ui.example.value = SHARED;
  ui.desc.textContent = ex
    ? `A shared program, started from the example “${ex.name}”. Pick an example to leave it.`
    : "A shared program. Pick an example to leave it.";
  ui.vpl.value = vpl;
  ui.events.value = events;
  atStart();
  ui.reset.hidden = true;
  renderTries();
  clearResults();
}

function renderTries() {
  ui.triesList.replaceChildren();
  ui.tries.hidden = !current;
  if (!current) return;
  current.controls.forEach((c, i) => {
    const b = el("button", { class: "btn btn-quiet", type: "button", "data-control": String(i), text: "Try it" });
    b.setAttribute("aria-label", `Try it: ${c.what}`);
    b.addEventListener("click", () => applyControl(c));
    ui.triesList.append(el("li", {}, el("span", { text: `What if ${c.what}?` }), b));
  });
}

// A control's edits, applied to the text on screen, then a run.
function applyControl(c) {
  const ta = editorOf(c.file);
  let text = ta.value;
  for (const e of c.edits) {
    if (text.split(e.find).length !== 2) {
      showStopped([{ severity: "error", file: c.file,
        message: "This change no longer fits the text: it was edited. Press “Restore the example”, then try again." }]);
      return;
    }
    text = text.replace(e.find, () => e.replace);
  }
  ta.value = text;
  showTab(c.file === "events" ? "events" : "program");
  run();
}

// ---------------------------------------------------------------- results

function clearResults() {
  ui.results.dataset.state = "idle";
  ui.summary.className = "summary";
  ui.summary.textContent = "Press Run to feed the events to the program.";
  ui.notes.hidden = true;
  ui.detections.hidden = true;
  renderLosses(null);
}

function renderLosses(losses) {
  ui.losses.replaceChildren();
  for (const [key, label] of LOSSES) {
    const n = losses ? losses[key] : null;
    const box = el("div", { class: "loss" + (n ? " lost" : ""), "data-loss": key },
      el("dt", { text: label }), el("dd", { text: n === null ? "–" : String(n) }));
    ui.losses.append(box);
  }
}

function renderNotes(notes) {
  ui.notes.replaceChildren();
  ui.notes.hidden = notes.length === 0;
  for (const n of notes) {
    const file = n.file === "events" ? "Events" : "Program";
    const at = n.line ? `${file}, line ${n.line}${n.column ? `, column ${n.column}` : ""}` : file;
    const kind = n.severity === "warning" ? "Warning" : "Error";
    const box = el("div", { class: `note ${n.severity}`, "data-line": n.line ? String(n.line) : "", "data-column": n.column ? String(n.column) : "" },
      el("div", { class: "where", text: `${kind} · ${at}${n.code ? ` · ${n.code}` : ""}` }),
      el("div", { class: "msg", text: n.message }));
    if (n.hint) box.append(el("div", { class: "hint", text: n.hint }));
    if (n.line) {
      const b = el("button", { type: "button", text: `Show line ${n.line}` });
      b.addEventListener("click", () => goTo(n.file, n.line, n.column));
      box.append(b);
    }
    ui.notes.append(box);
  }
}

function showStopped(notes) {
  ui.results.dataset.state = "error";
  const errors = notes.filter((n) => n.severity !== "warning").length;
  ui.summary.className = "summary error";
  ui.summary.textContent = `${errors === 1 ? "One error" : `${errors} errors`} stopped the run. Nothing was detected.`;
  renderNotes(notes);
  ui.detections.hidden = true;
}

const fmt = (v) => (v === null ? "null" : typeof v === "object" ? JSON.stringify(v) : String(v));

// `sentTo` says where each emit goes, for a column the table has when one goes
// by a `.to()`.
function renderEmits(emits, sentTo) {
  const cols = ["event_type", "timestamp"];
  for (const e of emits) for (const k of Object.keys(e)) if (!cols.includes(k)) cols.push(k);
  const sent = sentTo.some((to) => to);
  const dest = (to) => (to ? [to.connector, to.topic].filter(Boolean).join(" · ") : "");
  const head = el("tr", {}, ...cols.map((c) => el("th", { scope: "col", text: c === "event_type" ? "stream" : c })));
  if (sent) head.append(el("th", { scope: "col", text: ".to()" }));
  ui.table.tHead.replaceChildren(head);
  ui.table.tBodies[0].replaceChildren(...emits.map((e, i) => {
    const row = el("tr", {}, ...cols.map((c) => el("td", { class: typeof e[c] === "number" ? "num" : "", text: c in e ? fmt(e[c]) : "" })));
    if (sent) row.append(el("td", { text: dest(sentTo[i]) }));
    return row;
  }));
  ui.json.textContent = JSON.stringify(emits, null, 2);
  ui.detections.hidden = emits.length === 0;
}

function run() {
  if (ui.run.disabled) return;
  const t0 = performance.now();
  let out;
  try {
    out = JSON.parse(engine.simulate(ui.vpl.value, ui.events.value));
  } catch (e) {
    // A trap leaves the instance half-way, so it is not run again: a fresh
    // one is started, and Run works again once it is up.
    let why = "";
    try { why = engine.lastPanic(); } catch { /* the instance is gone */ }
    const stack = e instanceof RangeError;
    showStopped([{ severity: "error", file: "program",
      message: stack
        ? "The program ran out of stack in the browser: a function nests its calls too deep for it."
        : `The engine stopped on an internal error: ${why || e}.`,
      hint: stack
        ? "Calls nest at most 64 deep here; a long expression around a recursive call takes more stack per level. Make the recursion shallower."
        : "This is a bug in the engine, not in your program. Copy the share link to report it." }]);
    ui.run.disabled = true;
    ui.run.textContent = "Restarting the engine";
    startEngine().then(() => {
      ui.run.disabled = false;
      ui.run.textContent = "Run";
    }, () => { ui.run.textContent = "Reload to run again"; });
    return;
  }
  const ms = performance.now() - t0;
  // A run stopped before any event says nothing about losses: "–", not 0.
  renderLosses(out.ok || out.events_in > 0 ? out.losses : null);
  if (!out.ok) { showStopped(out.notes); revealResults(); return; }
  renderNotes(out.notes);
  renderEmits(out.emits, out.sent_to);
  const n = out.emits.length;
  const lost = Object.values(out.losses).reduce((a, b) => a + b, 0);
  ui.summary.className = "summary";
  ui.summary.replaceChildren(
    el("strong", { text: n === 0 ? "No detection" : n === 1 ? "1 detection" : `${n} detections` }),
    ` from ${out.events_in} ${out.events_in === 1 ? "event" : "events"}, in ${ms < 10 ? ms.toFixed(1) : Math.round(ms)} ms.`,
    lost ? " The engine let something go: see the counters below." : "");
  ui.results.dataset.state = "done";
  revealResults();
}

// ---------------------------------------------------------------- sharing
// The fragment carries the program and its events, deflated when the browser
// can, so nothing about them reaches a server.

const b64url = (bytes) => {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
};
const unb64url = (s) => Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));
const pipe = async (bytes, stream) => new Uint8Array(await new Response(new Blob([bytes]).stream().pipeThrough(stream)).arrayBuffer());

async function shareLink() {
  const body = new TextEncoder().encode(JSON.stringify({ p: ui.vpl.value, e: ui.events.value, x: current ? current.id : undefined }));
  const frag = "CompressionStream" in window
    ? "z=" + b64url(await pipe(body, new CompressionStream("deflate-raw")))
    : "u=" + b64url(body);
  return `${location.origin}${location.pathname}#${frag}`;
}

async function readFragment() {
  const h = location.hash.slice(1);
  if (!h) return false;
  const [k, v] = [h.slice(0, 2), h.slice(2)];
  if (k === "e=") { loadExample(decodeURIComponent(v)); return true; }
  try {
    let bytes;
    if (k === "z=") bytes = await pipe(unb64url(v), new DecompressionStream("deflate-raw"));
    else if (k === "u=") bytes = unb64url(v);
    else return false;
    const s = JSON.parse(new TextDecoder().decode(bytes));
    loadShared(String(s.p ?? ""), String(s.e ?? ""), s.x);
    return true;
  } catch {
    loadExample(EXAMPLES[0].id);
    ui.shareStatus.textContent = "That share link could not be read. The first example is shown instead.";
    return true;
  }
}

ui.share.addEventListener("click", async () => {
  const url = await shareLink();
  history.replaceState(null, "", url);
  try {
    await navigator.clipboard.writeText(url);
    ui.shareStatus.textContent = "Link copied. It holds the program and the events.";
  } catch {
    ui.shareStatus.textContent = "The link is in the address bar: copy it from there.";
  }
});

// ---------------------------------------------------------------- start

ui.example.addEventListener("change", () => {
  if (ui.example.value === SHARED) return;
  loadExample(ui.example.value);
  history.replaceState(null, "", `#e=${encodeURIComponent(ui.example.value)}`);
});
ui.reset.addEventListener("click", () => current && loadExample(current.id));
ui.run.addEventListener("click", run);
window.addEventListener("hashchange", readFragment);

fillPicker();
if (!(await readFragment())) loadExample(EXAMPLES[0].id);
showCaret();

try {
  await startEngine();
  ui.run.disabled = false;
  ui.run.textContent = "Run";
  ui.run.title = "Run (Ctrl+Enter)";
  document.body.dataset.ready = "true";
} catch (e) {
  ui.run.textContent = "Engine unavailable";
  ui.summary.className = "summary error";
  ui.summary.textContent = `The engine could not start in this browser: ${e.message || e}. A recent browser with WebAssembly is needed.`;
}
