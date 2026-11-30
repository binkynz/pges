#!/usr/bin/env bash
# Model checks Pges.tla and Relay.tla with TLC in Docker, one run per configuration, and checks each run's
# outcome: every configuration holds except NoVisibilityWait.cfg, which must violate NoGap, and
# RelayVersionOnly.cfg, which must violate NothingAfterDelete. A Relay*.cfg configuration checks Relay.tla.
#
# Usage: spec/tlc.sh [config.cfg ...]   (default: every configuration)
# Environment: TLC_WORKERS (default 4), TLC_CPUSET (passed to docker --cpuset-cpus, unset by default),
# TLC_TIMEOUT (seconds per run, default 3600), TLC_CACHE (where tla2tools.jar is kept).
set -euo pipefail

TLA_VERSION=1.7.4
TLA_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
JRE_IMAGE=eclipse-temurin:21-jre@sha256:d77e090ae1f6970c047b443c6f0a6c1358b0426d44432bb5a7753408cd43de0d

spec_dir=$(cd "$(dirname "$0")" && pwd)
cache=${TLC_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/pges-tla}
jar=$cache/tla2tools-$TLA_VERSION.jar
workers=${TLC_WORKERS:-4}
limit=${TLC_TIMEOUT:-3600}

mkdir -p "$cache"
if ! echo "$TLA_SHA256  $jar" | sha256sum --check --status 2>/dev/null; then
    curl -fsSL -o "$jar.part" \
        "https://github.com/tlaplus/tlaplus/releases/download/v$TLA_VERSION/tla2tools.jar"
    echo "$TLA_SHA256  $jar.part" | sha256sum --check --quiet
    mv "$jar.part" "$jar"
fi

# The expected last verdict of each configuration.
expect() {
    case "$1" in
        NoVisibilityWait.cfg) echo "Invariant NoGap is violated" ;;
        RelayVersionOnly.cfg) echo "Invariant NothingAfterDelete is violated" ;;
        *) echo "No error has been found" ;;
    esac
}

if [ $# -eq 0 ]; then
    set -- Pges.cfg Run.cfg ReaderWaits.cfg Liveness.cfg NoVisibilityWait.cfg \
        Relay.cfg RelayKafka.cfg RelayLiveness.cfg RelayVersionOnly.cfg
fi

status=0
for cfg in "$@"; do
    echo "== $cfg"
    case "$cfg" in
        Relay*) module=Relay.tla ;;
        *) module=Pges.tla ;;
    esac
    out=$(mktemp)
    # The timeout runs inside the container: killing the docker client would leave the container running.
    docker run --rm ${TLC_CPUSET:+--cpuset-cpus="$TLC_CPUSET"} \
        -v "$spec_dir:/spec:ro" -v "$jar:/tla2tools.jar:ro" -w /tmp "$JRE_IMAGE" \
        timeout "$limit" java -XX:+UseParallelGC -cp /tla2tools.jar tlc2.TLC -workers "$workers" -cleanup \
        -metadir /tmp/states -config "/spec/$cfg" "/spec/$module" >"$out" 2>&1 || true
    grep -E 'violated|No error|states generated|Finished in|^Error' "$out" || true
    if grep -qF "$(expect "$cfg")" "$out"; then
        echo "ok: $(expect "$cfg")"
    else
        echo "UNEXPECTED: wanted \"$(expect "$cfg")\"; full output in $out"
        status=1
        continue
    fi
    rm -f "$out"
done
exit $status
