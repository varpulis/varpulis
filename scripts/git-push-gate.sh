#!/usr/bin/env bash
#
# scripts/git-push-gate.sh — PreToolUse hook helper
#
# Wired into /home/cpo/cep/.claude/settings.local.json on the Bash tool's
# PreToolUse event. For every Bash invocation in this project the hook
# script is spawned with the tool input on stdin (JSON). If the command
# contains `git push`, we run the verify suite (`bash scripts/verify.sh`)
# of the repository the push runs in, and emit a
# `permissionDecision: "deny"` JSON if it fails — blocking the push at the
# harness level. Otherwise we emit `allow` immediately.
#
# The repository the push runs in: the directory of a `git -C <dir> push`,
# else the last `cd <dir>` before the push, else the hook input's `cwd`,
# else this process's directory; then that directory's
# `git rev-parse --show-toplevel`. A push from a worktree is verified in the
# worktree, not in the main checkout. A repository that does not carry
# this gate and scripts/verify.sh is not gated here.
# `PUSH_GATE_RESOLVE_ONLY=1` prints the repository a push would be
# verified in, and runs nothing.
#
# Why this exists: the verify suite already exists, CI runs it, CLAUDE.md
# documents it, the rust-core skill explains it, and memory says "always
# run before pushing" — but every layer is tribal knowledge that any
# agent (including Claude itself) can skip by going straight to
# `git push`. Convention without enforcement always loses; this script
# is the enforcement.
#
# Always exits 0. The decision is communicated via JSON on stdout —
# that's the modern PreToolUse contract per Claude Code's hook schema.
# Exiting non-zero would leave behavior undefined; exiting 0 with the
# correct JSON is well-specified.

set -uo pipefail

# Read the hook input from stdin. Claude Code sends a JSON object with
# `cwd`, `tool_name` and `tool_input.command` for Bash tool calls.
# Tolerate missing/empty stdin (manual invocation) by allowing through.
input_json=""
if ! [ -t 0 ]; then
    input_json=$(cat)
fi

command=""
hook_cwd=""
if [ -n "$input_json" ]; then
    command=$(printf '%s' "$input_json" | jq -r '.tool_input.command // empty' 2>/dev/null || true)
    hook_cwd=$(printf '%s' "$input_json" | jq -r '.cwd // empty' 2>/dev/null || true)
fi

emit_allow() {
    printf '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow"}}\n'
}

emit_deny() {
    local reason=$1
    jq -nc --arg r "$reason" \
        '{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"deny","permissionDecisionReason":$r}}'
}

# Fast-path: only gate `git push` and `git -C <dir> push`. Everything else
# is allowed without even spawning verify.sh. A match anywhere catches
# chained commands like `git commit -m '...' && git push origin main`.
word='("[^"]*"|'"'"'[^'"'"']*'"'"'|[^[:space:];&|]+)'
push_re="git[[:space:]]+(-C[[:space:]]+$word[[:space:]]+)?push"
if ! [[ $command =~ $push_re ]]; then
    emit_allow
    exit 0
fi
push_words=${BASH_REMATCH[0]}
dash_c_dir=${BASH_REMATCH[2]}

# Strip one pair of surrounding quotes, expand a leading `~`.
unquote() {
    local w=$1
    if [[ $w == \"*\" || $w == \'*\' ]]; then
        w=${w:1:${#w}-2}
    fi
    if [[ $w == "~" || $w == "~/"* ]]; then
        w=$HOME${w:1}
    fi
    printf '%s' "$w"
}

# `$2` taken from directory `$1`.
resolve_from() {
    case $2 in
        /*) printf '%s' "$2" ;;
        *) printf '%s/%s' "$1" "$2" ;;
    esac
}

# The directory the push runs in (see the header): from the hook's `cwd`,
# each `cd` before the push in turn, then the push's own `-C`.
push_directory() {
    local dir=$hook_cwd
    if [ -z "$dir" ] || ! [ -d "$dir" ]; then
        dir=$PWD
    fi
    local before=${command%%"$push_words"*}
    local cd_re="^(cd|pushd)[[:space:]]+$word"
    local segment
    while IFS= read -r segment; do
        segment=${segment#"${segment%%[![:space:](]*}"}
        if [[ $segment =~ $cd_re ]]; then
            dir=$(resolve_from "$dir" "$(unquote "${BASH_REMATCH[2]}")")
        fi
    done < <(printf '%s\n' "$before" | sed -E 's/(&&|\|\||;)/\n/g')
    if [ -n "$dash_c_dir" ]; then
        dir=$(resolve_from "$dir" "$(unquote "$dash_c_dir")")
    fi
    printf '%s' "$dir"
}

push_dir=$(push_directory)
repo_root=$(git -C "$push_dir" rev-parse --show-toplevel 2>/dev/null) || {
    emit_deny "git-push-gate: cannot tell which repository this push runs in ($push_dir is not in one) — aborting push"
    exit 0
}

if [ "${PUSH_GATE_RESOLVE_ONLY:-}" = "1" ]; then
    printf '%s\n' "$repo_root"
    exit 0
fi

# A repository that does not carry this gate and its verify suite is not
# this gate's push.
if ! [ -f "$repo_root/scripts/git-push-gate.sh" ] || ! [ -f "$repo_root/scripts/verify.sh" ]; then
    emit_allow
    exit 0
fi

# This IS a git-push. Determine WHAT is being pushed.
cd "$repo_root" || {
    emit_deny "git-push-gate: cannot cd $repo_root — aborting push"
    exit 0
}

# Multi-language awareness: this repo contains Rust crates, TypeScript
# (stream-builder), Vue, Node demos, etc. The Rust verify suite
# (fmt + audit + deny + clippy) only needs to run when Rust files are
# being pushed. For other technologies, no verify suite is wired yet —
# they pass through. Add their gates here when they exist.
#
# Decide between three outcomes:
#   (a) Diff is empty (already up-to-date with upstream): allow.
#       git itself will report "Everything up-to-date" — nothing to gate.
#   (b) Diff is non-empty AND contains only non-Rust files: allow.
#       (No verify suite configured for those techs yet.)
#   (c) Diff is non-empty AND contains Rust files, OR we couldn't
#       compute the diff at all (new branch / detached HEAD / no
#       remote configured): run the Rust verify suite. The "couldn't
#       compute" path is the conservative fallback — over-verifying
#       is friction; under-verifying is the bug this gate exists to fix.

# Returns 0 on success and prints (possibly empty) file list.
# Returns non-zero if no upstream could be determined.
detect_changed_files() {
    local branch upstream
    branch=$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)
    if [ -n "$branch" ] && git rev-parse --verify --quiet "origin/$branch" >/dev/null 2>&1; then
        upstream="origin/$branch"
    elif git rev-parse --verify --quiet "origin/main" >/dev/null 2>&1; then
        upstream="origin/main"
    else
        return 1
    fi
    git diff --name-only "$upstream"..HEAD 2>/dev/null
}

if changed=$(detect_changed_files); then
    if [ -z "$changed" ]; then
        # (a) Nothing to push.
        emit_allow
        exit 0
    fi
    if ! printf '%s\n' "$changed" \
        | grep -qE '\.rs$|^Cargo\.(toml|lock)$|/Cargo\.toml$|^crates/|^scripts/verify\.sh$|^Makefile$|^deny\.toml$|^rust-toolchain'; then
        # (b) Non-Rust-only push. No verify suite configured for
        # other techs yet — pass through.
        emit_allow
        exit 0
    fi
    # Fall through to (c) — diff has Rust files.
fi
# else (c) — couldn't determine upstream, run verify defensively.

# Capture verify output (last 120 lines is enough context for the agent
# to understand which gate failed without flooding the response).
verify_output=$(bash scripts/verify.sh 2>&1)
verify_status=$?

if [ $verify_status -eq 0 ]; then
    emit_allow
    exit 0
fi

truncated=$(printf '%s' "$verify_output" | tail -120)
reason="verify suite FAILED (exit $verify_status) — git push BLOCKED. Run \`make verify\` locally, fix the gate that failed, and re-push. Last 120 lines:

$truncated"
emit_deny "$reason"
exit 0
