#!/usr/bin/env bash
# Fails on a literal `Duration::from_*` in library code: outside a `const` line, and before the file's first
# `#[cfg(test)]` (test modules sit at the bottom of a file). Comment lines are skipped. AGENTS.md, Constants.
set -euo pipefail

cd "$(dirname "$0")/.."

hits=$(
  find crates/*/src -name '*.rs' -print | LC_ALL=C sort | xargs awk '
    FNR == 1 { test = 0 }
    /^[[:space:]]*#\[cfg\(test\)\]/ { test = 1 }
    !test && /Duration::from_(secs|millis|micros|nanos)\([0-9]/ && !/(^|[^[:alnum:]_])const / \
      && !/^[[:space:]]*\/\// { print FILENAME ":" FNR ": " $0 }
  '
)

if [ -n "$hits" ]; then
  echo "$hits"
  echo "literal Duration outside a const or test module; name it as a const (AGENTS.md, Constants)" >&2
  exit 1
fi
