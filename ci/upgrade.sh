#!/usr/bin/env bash
# The upgrade job of .github/workflows/ci.yml: builds a database with the release ci/upgrade pins, from
# crates.io, then runs this repository's code on it (crates/pges/tests/upgrade.rs). Run it from the
# repository root with DATABASE_URL set to an empty database.
#
# 0.2.0 replaced migration 0001, and there is no upgrade path from 0.1.x. While ci/upgrade pins a release
# older than 0.2.0, the check is skipped, but only as long as the workspace is at 0.2.0, the release that
# replaced 0001. Once the workspace is past it, 0.2.0 is out, and an older pin fails the job: pin the newest
# release in ci/upgrade (AGENTS.md, Releasing).
set -euo pipefail

# The first release a database can be upgraded from.
first_upgradable=0.2.0

pinned=$(sed -n '/^name = "pges"$/{n;s/^version = "\(.*\)"$/\1/p;}' ci/upgrade/Cargo.lock)
workspace=$(sed -n '/^\[workspace\.package\]$/,/^\[/{s/^version = "\(.*\)"$/\1/p;}' Cargo.toml)
if [[ -z $pinned || -z $workspace ]]; then
  echo "cannot read the pinned release ('$pinned') or the workspace version ('$workspace')" >&2
  exit 1
fi

# Whether version $1 is lower than version $2.
older() {
  [[ $1 != "$2" && $(printf '%s\n%s\n' "$1" "$2" | sort -V | head -n 1) == "$1" ]]
}

if older "$pinned" "$first_upgradable"; then
  if [[ $workspace == "$first_upgradable" ]]; then
    echo "::notice::Upgrade check skipped: ci/upgrade pins pges $pinned, and there is no upgrade path from" \
      "releases before $first_upgradable. Pin $first_upgradable in ci/upgrade once it is published."
    exit 0
  fi
  echo "::error::ci/upgrade pins pges $pinned, older than $first_upgradable, but the workspace is at" \
    "$workspace: pin the newest release in ci/upgrade/Cargo.toml (AGENTS.md, Releasing)."
  exit 1
fi

echo "Upgrading a database built by pges $pinned to this repository's $workspace"
cargo run --locked --manifest-path ci/upgrade/Cargo.toml
PGES_UPGRADE_DATABASE_URL=$DATABASE_URL \
  cargo test -p pges --features wake-inproc,sequencer-outbox --test upgrade -- --ignored
