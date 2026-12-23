.PHONY: build test ci hooks clean install install-codex dist

BIN_DIR := bin
DIST_DIR := dist
# Release version: pass VERSION=v1.0.0 explicitly (the release workflow does), or
# fall back to git describe ONLY when the checkout sits exactly on a tag. Any
# other source build stays an uninjected dev build — a pseudo-version like
# v1.0.0-5-gSHA would sort as a prerelease OLDER than the latest release, arming
# the update checker with a false "update available" that /c3:update would then
# DOWNGRADE. Dev builds disable the checker entirely (version.IsDev).
VERSION ?= $(shell git describe --tags --exact-match 2>/dev/null)
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64
# Inject the build version so a binary knows its own release identity (the
# auto-updater compares it against the latest GitHub release). Kept in sync with
# scripts/package.sh's VERSIONPKG. Empty VERSION ⇒ no injection ⇒ dev build.
BUILD_ID := $(shell git describe --always --dirty 2>/dev/null || echo dev)
VERSION_LDFLAGS := -X github.com/Andrometiq/c3/internal/buildidentity.ID=$(BUILD_ID)  $(if $(VERSION),-X github.com/Andrometiq/c3/internal/version.Version=$(VERSION),)

build:
	@mkdir -p $(BIN_DIR)
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-broker ./cmd/c3-broker
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-claude-adapter ./cmd/c3-claude-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-codex-adapter ./cmd/c3-codex-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-grok-adapter ./cmd/c3-grok-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-agy-adapter ./cmd/c3-agy-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-cursor-adapter ./cmd/c3-cursor-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-dcode-adapter ./cmd/c3-dcode-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-t3-adapter ./cmd/c3-t3-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/c3-desktop-adapter ./cmd/c3-desktop-adapter
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/codex ./cmd/codex
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/claude-shim ./cmd/claude-shim
	go build -ldflags "$(VERSION_LDFLAGS)" -o $(BIN_DIR)/migrate-legacy ./cmd/migrate-legacy

test:
	go test ./...

ci:
	./scripts/ci.sh check test cross

hooks:
	git config core.hooksPath .githooks
	@echo "installed C3 git hooks from .githooks/"

clean:
	rm -rf $(BIN_DIR)

install:
	go install -ldflags "$(VERSION_LDFLAGS)" \
	./cmd/c3-broker ./cmd/c3-claude-adapter ./cmd/c3-codex-adapter \
	./cmd/c3-grok-adapter ./cmd/c3-agy-adapter ./cmd/c3-cursor-adapter ./cmd/c3-dcode-adapter ./cmd/c3-t3-adapter ./cmd/c3-desktop-adapter \
	./cmd/claude-shim ./cmd/migrate-legacy

# Opt-in: this binary is named `codex` so putting it in GOBIN shadows the real
# Codex CLI. The guarded end-user path is INSTALL.md §5.
install-codex:
	go install -ldflags "$(VERSION_LDFLAGS)" ./cmd/codex

# Cross-compile every platform into $(DIST_DIR)/ as release tarballs + SHA256SUMS.
# Mirrors what .github/workflows/release.yml runs on a v* tag, for local testing.
dist:
	@rm -rf $(DIST_DIR) && mkdir -p $(DIST_DIR)
	@set -eu; for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; \
		sh scripts/package.sh $$os $$arch $(VERSION) $(DIST_DIR); \
	done
	@cd $(DIST_DIR) && { sha256sum *.tar.gz > SHA256SUMS 2>/dev/null || shasum -a 256 *.tar.gz > SHA256SUMS; }
	@echo "built $(DIST_DIR)/:"; ls -1 $(DIST_DIR)
