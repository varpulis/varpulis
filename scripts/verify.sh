#!/usr/bin/env bash
#
# scripts/verify.sh — local verification suite (fmt + clippy + audit + deny + doc)
#
# Mirrors the gates that CI runs so a clean local pass should keep CI green.
# Idempotent: safe to re-run; no state outside cargo's target dir is touched.
# Exits non-zero on the first failing step and prints which step failed.
#
# Usage:
#     ./scripts/verify.sh            # run all gates
#     SKIP_AUDIT=1 ./scripts/verify.sh
#     SKIP_DENY=1  ./scripts/verify.sh
#     SKIP_FMT=1   ./scripts/verify.sh
#     SKIP_CLIPPY=1 ./scripts/verify.sh
#     SKIP_DOC=1   ./scripts/verify.sh
#

set -Eeuo pipefail  # -E so the ERR trap fires inside run_step functions

# ----- presentation ---------------------------------------------------------
if [[ -t 1 ]]; then
    BOLD=$'\e[1m'; DIM=$'\e[2m'
    RED=$'\e[31m'; GREEN=$'\e[32m'; YELLOW=$'\e[33m'; CYAN=$'\e[36m'
    RESET=$'\e[0m'
else
    BOLD=""; DIM=""; RED=""; GREEN=""; YELLOW=""; CYAN=""; RESET=""
fi

CURRENT_STEP=""
on_err() {
    local exit_code=$?
    echo
    echo "${RED}${BOLD}✗ verify suite FAILED at step:${RESET} ${RED}${CURRENT_STEP}${RESET}" >&2
    echo "${RED}  exit code: ${exit_code}${RESET}" >&2
    exit "$exit_code"
}
trap on_err ERR

# Per-step timing helper. Captures wall time in ms via GNU date %s%N.
run_step() {
    local label=$1; shift
    CURRENT_STEP="$label"
    echo
    echo "${CYAN}${BOLD}→ ${label}${RESET}"
    local start end duration_ms
    start=$(date +%s%N)
    "$@"
    end=$(date +%s%N)
    duration_ms=$(( (end - start) / 1000000 ))
    printf '  %b✓ %s%b %b(%dms)%b\n' \
        "$GREEN" "$label" "$RESET" "$DIM" "$duration_ms" "$RESET"
}

# Anchor to repo root so relative paths inside cargo behave the same
# regardless of the caller's CWD.
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$REPO_ROOT"

OVERALL_START=$(date +%s%N)
echo "${BOLD}verify suite${RESET}  ${DIM}(${REPO_ROOT})${RESET}"

# Steps are ordered cheapest-first so a failing commit fails fast: a
# license violation should cost ~10s to detect, not 90s of clippy
# compilation. fmt → audit → deny → clippy.

# ----- 1. nightly rustfmt (~1s) ---------------------------------------------
fmt_step() {
    cargo +nightly fmt --all -- --check
}
if [[ "${SKIP_FMT:-0}" != "1" ]]; then
    run_step "cargo +nightly fmt --check" fmt_step
else
    echo "${YELLOW}  · skipping fmt (SKIP_FMT=1)${RESET}"
fi

# ----- 2. cargo audit (~5s) -------------------------------------------------
audit_step() {
    cargo audit
}
if [[ "${SKIP_AUDIT:-0}" != "1" ]]; then
    run_step "cargo audit" audit_step
else
    echo "${YELLOW}  · skipping audit (SKIP_AUDIT=1)${RESET}"
fi

# ----- 3. cargo deny (~10s) -------------------------------------------------
deny_step() {
    cargo deny check
}
if [[ "${SKIP_DENY:-0}" != "1" ]]; then
    run_step "cargo deny check" deny_step
else
    echo "${YELLOW}  · skipping deny (SKIP_DENY=1)${RESET}"
fi

# ----- 4. clippy -------------------------------------------------------------
clippy_step() {
    cargo clippy --workspace --all-targets -- -D warnings
}
if [[ "${SKIP_CLIPPY:-0}" != "1" ]]; then
    run_step "cargo clippy (workspace, -D warnings)" clippy_step
else
    echo "${YELLOW}  · skipping clippy (SKIP_CLIPPY=1)${RESET}"
fi

# ----- 5. cargo doc (intra-doc links) ---------------------------------------
#
# The Documentation job is nightly-only, so a broken intra-doc link lands on
# main and sits there until the next scheduled run. That has happened twice,
# both times the same way: a doc comment linking to an item behind a non-default
# feature, which cannot resolve on the default-feature build rustdoc does. Both
# were caught by the nightly rather than before the push.
#
# It belongs here rather than on the PR gate: the check costs a compile the
# author's machine has usually already done, and spending shared CI minutes on
# every PR to catch a mistake the author can catch for free is the wrong trade.
# The nightly job stays as the backstop.
#
# CI's four single-gate jobs call this script with the other steps skipped, and
# they set SKIP_DOC=1 too: the documentation has a job of its own.
doc_step() {
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
}
if [[ "${SKIP_DOC:-0}" != "1" ]]; then
    run_step "cargo doc --workspace --no-deps (-D warnings)" doc_step
else
    echo "${YELLOW}  · skipping doc (SKIP_DOC=1)${RESET}"
fi

# ----- summary --------------------------------------------------------------
OVERALL_END=$(date +%s%N)
TOTAL_MS=$(( (OVERALL_END - OVERALL_START) / 1000000 ))
echo
echo "${GREEN}${BOLD}✓ verify suite green${RESET} ${DIM}(${TOTAL_MS}ms total)${RESET}"
