# Varpulis — top-level developer entry-points.
#
# Thin wrappers over scripts in `scripts/`. The script remains the source
# of truth — make targets exist so `make <target>` works without remembering
# the path. CI invokes the same scripts directly.

.PHONY: verify verify-fmt verify-clippy verify-audit verify-deny verify-doc playground playground-test help

# Run the full local verification suite (fmt + clippy + audit + deny + doc).
# Mirrors the gates that CI enforces.
verify:
	@bash scripts/verify.sh

# Convenience subsets — useful while iterating on a single gate.
verify-fmt:
	@SKIP_CLIPPY=1 SKIP_AUDIT=1 SKIP_DENY=1 SKIP_DOC=1 bash scripts/verify.sh

verify-clippy:
	@SKIP_FMT=1 SKIP_AUDIT=1 SKIP_DENY=1 SKIP_DOC=1 bash scripts/verify.sh

verify-audit:
	@SKIP_FMT=1 SKIP_CLIPPY=1 SKIP_DENY=1 SKIP_DOC=1 bash scripts/verify.sh

verify-deny:
	@SKIP_FMT=1 SKIP_CLIPPY=1 SKIP_AUDIT=1 SKIP_DOC=1 bash scripts/verify.sh

verify-doc:
	@SKIP_FMT=1 SKIP_CLIPPY=1 SKIP_AUDIT=1 SKIP_DENY=1 bash scripts/verify.sh

# The browser playground: the engine in WebAssembly, a static page
# (site/playground/DEPLOY.md). Output in site/playground/dist/.
playground:
	@bash scripts/build-playground.sh

# Build it, then run every example, its controls and its share link in a
# headless Chromium (Python Playwright).
playground-test: playground
	@python3 tests/playground/test_playground.py site/playground/dist

help:
	@echo "Targets:"
	@echo "  make verify          Run fmt + clippy + audit + deny + doc (full local suite)"
	@echo "  make verify-fmt      Run only nightly rustfmt --check"
	@echo "  make verify-clippy   Run only per-crate clippy with -D warnings"
	@echo "  make verify-audit    Run only cargo audit"
	@echo "  make verify-deny     Run only cargo deny check"
	@echo "  make verify-doc      Run only cargo doc with -D warnings (intra-doc links)"
	@echo "  make playground      Build the browser playground into site/playground/dist"
	@echo "  make playground-test Build it and run every example in a headless browser"
