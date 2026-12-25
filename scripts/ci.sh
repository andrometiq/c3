#!/bin/sh

# One source of truth for the commit hook, `make ci` and GitHub Actions.
#
# Usage: scripts/ci.sh [stage ...]
#
#   check   gofmt, build and vet, then vet for windows, darwin and linux/arm64:
#           a file that can't compile there fails here, without a cross-build
#   test    the Go tests, and the Python tests of the speech handlers
#   cross   build all six release targets
#   python  the live-matrix Python suites (minutes long)
#   browser the board and web chat checks in Chromium (minutes long). Without a
#           browser they are skipped, and fail in CI
#
# No stage means `check test`, which is what the commit hook runs. `make ci`,
# the gate before a push, adds `cross`. Hosted CI runs all five stages, `python`
# only when its files have not passed before (.github/workflows/ci.yml).
set -eu

[ $# -gt 0 ] || set -- check test

needs_go=false
for stage in "$@"; do
	case $stage in
	check | test | cross | browser) needs_go=true ;;
	python) ;;
	*)
		echo "scripts/ci.sh: unknown stage '$stage' (stages: check test cross python browser)" >&2
		exit 2
		;;
	esac
done

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"

if $needs_go; then
	# Run on the Go version go.mod's go line names, which is what hosted CI
	# installs (setup-go reads it), so a newer local Go can't pass what CI fails
	# (Go 1.25 vs 1.27 json decoding, 2026-10). The go command downloads that
	# toolchain once if it is missing; gofmt comes from the same toolchain.
	go_version=$(sed -n 's/^go \([0-9][0-9.]*\).*/\1/p' go.mod)
	case $go_version in
	*.*.*) ;;
	*.*) go_version="$go_version.0" ;; # "go 1.N" names the language; the release is 1.N.0
	*)
		echo "scripts/ci.sh: cannot read the go version from go.mod" >&2
		exit 1
		;;
	esac
	export GOTOOLCHAIN="go${go_version}"
	if ! go_banner=$(go version); then
		echo "scripts/ci.sh: Go ${go_version} toolchain is not available (offline and not cached?)" >&2
		exit 1
	fi
	echo "==> go ${go_version} (${go_banner})"
fi

for stage in "$@"; do
	case $stage in
	check)
		echo "==> formatting"
		unformatted=$("$(go env GOROOT)/bin/gofmt" -l .)
		if [ -n "$unformatted" ]; then
			echo "These files are not gofmt-clean:" >&2
			printf '%s\n' "$unformatted" >&2
			echo "Run: gofmt -w <files>" >&2
			exit 1
		fi

		echo "==> build"
		go build ./...

		echo "==> vet"
		go vet ./...

		# Vet type-checks sources and tests. linux/arm64 is here because some
		# system calls exist on amd64 only.
		for target in windows/amd64 darwin/amd64 linux/arm64; do
			echo "==> vet $target sources and tests"
			GOOS=${target%/*} GOARCH=${target#*/} CGO_ENABLED=0 go vet ./...
		done
		;;
	test)
		echo "==> test"
		go test ./...

		# These build a program of the module. Go doesn't know that they depend on
		# it, so their stored result would hide a failure.
		echo "==> test again, not from stored results: tests that build a program"
		go test -count=1 \
			-run '^(TestBuildIdentityEmbedding|TestInstallClaudeShim_SelfTest|TestShim_EndToEnd_ExecsRealClaudeWithInjectedFlag)$' \
			./internal/buildidentity ./cmd/c3-broker ./cmd/claude-shim

		echo "==> speech tests (python)"
		for file in $(find plugins/c3 -name 'test_*.py' | sort); do
			echo "  -> $file"
			grep -q '^import own_home' "$file" || { echo "it must import own_home, or it runs in your own home" >&2; exit 1; }
			PYTHONPATH=plugins/c3 python3 "$file" --quiet
		done
		;;
	cross)
		echo "==> cross-compile release targets"
		for target in \
			linux/amd64 \
			linux/arm64 \
			darwin/amd64 \
			darwin/arm64 \
			windows/amd64 \
			windows/arm64
		do
			echo "  -> $target"
			GOOS=${target%/*} GOARCH=${target#*/} CGO_ENABLED=0 go build ./...
		done
		;;
	python)
		echo "==> python live-matrix suites"
		python3 -m unittest discover -s scripts/live-matrix -p 'test_*.py'
		;;
	browser)
		trap 'exit 130' INT TERM # a stopped check ends in order, as one that failed does
		failed=
		for file in scripts/board/check-*.mjs; do
			echo "==> $file"
			node "$file" && continue
			echo "==> once more: some steps are timed, and a busy machine can miss them"
			node "$file" || failed="$failed $file"
		done
		if [ -n "$failed" ]; then
			echo "These browser checks failed:$failed" >&2
			exit 1
		fi
		;;
	esac
done

echo "==> CI gate passed ($*)"
