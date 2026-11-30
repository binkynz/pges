#!/usr/bin/env bash
# Runs every pges-bench command on a dedicated Ubuntu 24.04 machine and keeps the raw results in
# bench/results/<commit>/, then writes docs/benchmarks.md from them. bench/README.md ("Published run")
# describes it; `bench/run.sh --help` lists the options and environment variables.
#
# Run it as root from a checkout of the commit to measure. It installs PostgreSQL 18 (PGDG), build tools
# and Rust, configures the main cluster with pges-bench's durable settings, builds pges-bench, and runs
# each step. A step whose results exist is skipped, so after a failure it can simply run again.
set -euo pipefail

usage() {
	cat <<'EOF'
Usage: bench/run.sh [--quick] [--no-install] [--force]

  --quick       a dry run at tiny sizes, into bench/results/<commit>-quick/; does not touch docs/
  --no-install  skip apt and rustup (they already ran)
  --force       run every step again, even those with results

Environment:
  PGES_BENCH_COMMANDS      steps to run, space- or comma-separated (default: all, in order)
                           "scale" means every scale-* step
  PGES_BENCH_SCALE_STREAMS streams `scale fill` generates (default 100000000; 2000 with --quick)
  PGES_BENCH_ARGS_<STEP>   replaces the options of a step, e.g. PGES_BENCH_ARGS_APPEND="--duration 10s"
                           (STEP upper-cased, - as _; the step's command words stay)
  PGES_BENCH_SET           extra server settings, "name=value name=value"
  PGES_BENCH_RESULTS       results root (default <repo>/bench/results)
  PGES_BENCH_URL           benchmark this server instead: nothing is installed or configured, and
                           sync-replica needs PGES_BENCH_STANDBY=external (a standby named pges_standby)
  PGES_BENCH_BIN           a pges-bench binary to use instead of building one
EOF
}

quick=0
install=1
force=0
while (($#)); do
	case $1 in
	--quick) quick=1 ;;
	--no-install) install=0 ;;
	--force) force=1 ;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		usage >&2
		exit 2
		;;
	esac
	shift
done

log() { printf '[run.sh %(%H:%M:%S)T] %s\n' -1 "$*" >&2; }
die() {
	log "error: $*"
	exit 1
}

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
commit=$(git -C "$repo" rev-parse --short=12 HEAD)
dirty=false
if ! git -C "$repo" diff --quiet HEAD -- . ':!bench/results' ':!docs/benchmarks.md'; then
	dirty=true
	commit="$commit-dirty"
fi
run_id=$commit
((quick)) && run_id="$commit-quick"
out=${PGES_BENCH_RESULTS:-$repo/bench/results}/$run_id

pg_version=18
pg_bin=/usr/lib/postgresql/$pg_version/bin
pg_port=5432
socket=/var/run/postgresql
conf_dir=/etc/postgresql/$pg_version/main/conf.d
settings_file=$conf_dir/pges-bench.conf
standby_dir=/var/lib/postgresql/$pg_version/pges_standby
standby_port=5433
state=/var/lib/pges-bench

# Managed: this script owns the machine's PostgreSQL. External: PGES_BENCH_URL names a server it only uses.
if [[ -n ${PGES_BENCH_URL:-} ]]; then
	managed=0
	url=$PGES_BENCH_URL
	install=0
else
	managed=1
	url="postgres://postgres@localhost/postgres?host=$socket&port=$pg_port"
fi

# Runs a command as the database client: the postgres OS user, which the Unix socket's peer
# authentication admits as the role postgres. An external server is reached as the calling user.
as_client() {
	if ((managed)); then
		runuser -u postgres -- "$@"
	else
		"$@"
	fi
}

sql() { as_client env PGOPTIONS="-c client_min_messages=warning" psql -X -q -A -t -v ON_ERROR_STOP=1 -d "$url" -c "$1"; }

preflight() {
	((managed)) || return 0
	[[ $EUID -eq 0 ]] || die "run as root (or set PGES_BENCH_URL to benchmark another server)"
	# shellcheck disable=SC1091
	. /etc/os-release
	[[ ${ID:-} == ubuntu && ${VERSION_ID:-} == 24.04 ]] || die "needs Ubuntu 24.04, not ${PRETTY_NAME:-unknown}"
}

install_packages() {
	((install)) || return 0
	log "installing packages"
	export DEBIAN_FRONTEND=noninteractive
	apt-get update -q
	apt-get install -y -q --no-install-recommends \
		ca-certificates curl gnupg lsb-release postgresql-common \
		build-essential pkg-config git jq rustup util-linux procps
	# The PostgreSQL Global Development Group's repository, through the script postgresql-common ships.
	if [[ ! -f /etc/apt/sources.list.d/pgdg.list && ! -f /etc/apt/sources.list.d/pgdg.sources ]]; then
		/usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y
	fi
	apt-get install -y -q "postgresql-$pg_version" "postgresql-client-$pg_version"

	toolchain=$(grep -m1 -oP 'toolchain: \K[0-9.]+' "$repo/.github/workflows/ci.yml")
	rustup toolchain install "$toolchain" --profile minimal
}

build() {
	if [[ -n ${PGES_BENCH_BIN:-} ]]; then
		bin=$PGES_BENCH_BIN
		return 0
	fi
	toolchain=$(grep -m1 -oP 'toolchain: \K[0-9.]+' "$repo/.github/workflows/ci.yml")
	log "building pges-bench at $commit with Rust $toolchain"
	mkdir -p "$state"
	(cd "$repo" && CARGO_TARGET_DIR=$state/target rustup run "$toolchain" cargo build --release --locked -p pges-bench)
	# Installed where the postgres user can run it; the checkout may sit in a private home directory.
	bin=/usr/local/lib/pges-bench/$commit/pges-bench
	install -D -m 0755 "$state/target/release/pges-bench" "$bin"
}

# Writes pges-bench's durable settings, sized for this machine's memory, and restarts the main cluster.
configure() {
	((managed)) || return 0
	local memory_mb shared effective
	memory_mb=$(($(awk '/^MemTotal:/ { print $2 }' /proc/meminfo) / 1024))
	shared=$((memory_mb / 4))
	effective=$((memory_mb * 3 / 4))

	log "configuring PostgreSQL $pg_version (shared_buffers ${shared}MB)"
	mkdir -p "$conf_dir"
	{
		echo "# Written by bench/run.sh: pges-bench server settings, sized for this machine. Later lines win."
		"$bin" server settings | sed -E "s/^([a-z_.]+) = (.*)$/\1 = '\2'/"
		printf "shared_buffers = '%sMB'\n" "$shared"
		printf "effective_cache_size = '%sMB'\n" "$effective"
		for setting in ${PGES_BENCH_SET:-}; do
			[[ $setting == *=* ]] || die "PGES_BENCH_SET takes name=value, not $setting"
			value=${setting#*=}
			printf "%s = '%s'\n" "${setting%%=*}" "${value//\'/\'\'}"
		done
	} >"$settings_file.tmp"
	chmod 0644 "$settings_file.tmp"
	mv "$settings_file.tmp" "$settings_file"

	pg_ctlcluster "$pg_version" main restart
	for _ in $(seq 60); do
		as_client pg_isready -q -h "$socket" -p "$pg_port" && break
		sleep 1
	done
	# Scratch databases are created from template1, so they get the extensions the benchmarks read.
	for database in postgres template1; do
		as_client psql -X -q -v ON_ERROR_STOP=1 -h "$socket" -p "$pg_port" -d "$database" \
			-c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" \
			-c "CREATE EXTENSION IF NOT EXISTS pg_walinspect"
	done
}

# The standby sync-replica needs: a second cluster on this machine, streaming over the Unix socket through
# the physical slot pges_standby, named pges_standby, synchronising failover slots. It lives only for that
# step, so it neither replays the other steps' WAL nor holds WAL while stopped.
standby_up() {
	standby_down
	if [[ $(sql "SELECT count(*) FROM pg_database WHERE datname = 'pges_scale'") != 0 && -z ${PGES_BENCH_STANDBY_WITH_SCALE:-} ]]; then
		die "pges_scale exists and the standby's base backup would copy it; drop it first, or set PGES_BENCH_STANDBY_WITH_SCALE=1"
	fi
	log "starting the standby"
	sql "SELECT pg_create_physical_replication_slot('pges_standby', true)" >/dev/null
	as_client "$pg_bin/pg_basebackup" -h "$socket" -p "$pg_port" -U postgres -d "dbname=postgres" \
		-S pges_standby -D "$standby_dir" -R -X stream -c fast
	as_client tee "$standby_dir/postgresql.conf" >/dev/null <<EOF
include '$settings_file'
shared_buffers = '$(($(awk '/^MemTotal:/ { print $2 }' /proc/meminfo) / 1024 / 8))MB'
port = $standby_port
listen_addresses = ''
unix_socket_directories = '$socket'
cluster_name = 'pges_standby'
hot_standby = on
hot_standby_feedback = on
sync_replication_slots = on
hba_file = '$standby_dir/pg_hba.conf'
ident_file = '$standby_dir/pg_ident.conf'
EOF
	printf 'local all all peer\nlocal replication all peer\n' | as_client tee "$standby_dir/pg_hba.conf" >/dev/null
	as_client touch "$standby_dir/pg_ident.conf"
	as_client "$pg_bin/pg_ctl" -D "$standby_dir" -l "$standby_dir.log" -w -t 600 start
	for _ in $(seq 120); do
		[[ $(sql "SELECT count(*) FROM pg_stat_replication WHERE application_name = 'pges_standby' AND state = 'streaming'") == 1 ]] && return 0
		sleep 1
	done
	die "the standby did not stream within 2 minutes; see $standby_dir.log"
}

# Stops and deletes the standby, drops its slot, and makes sure no commit waits for it.
standby_down() {
	((managed)) || return 0
	sql "ALTER SYSTEM RESET synchronous_standby_names" >/dev/null
	sql "ALTER SYSTEM RESET synchronized_standby_slots" >/dev/null
	sql "SELECT pg_reload_conf()" >/dev/null
	if [[ -f $standby_dir/postmaster.pid ]]; then
		as_client "$pg_bin/pg_ctl" -D "$standby_dir" -m fast -w stop || true
	fi
	rm -rf -- "$standby_dir"
	# The walsender may take a moment to exit after the standby stops; the slot stays active until then.
	for _ in $(seq 30); do
		[[ $(sql "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pges_standby' AND active") == 0 ]] && break
		sleep 1
	done
	sql "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'pges_standby' AND NOT active" >/dev/null
	[[ $(sql "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pges_standby'") == 0 ]] ||
		die "the slot pges_standby is still in use"
}

# The kernel version alone: the ABI number and flavour after it (-generic, or a provider's name) belong to a
# distribution's kernel series, which can name the provider.
kernel_release() { uname -r | cut -d- -f1; }

# The size and kind of the disk holding $1, without its device name or model, which can name a provider.
data_disk() {
	local parent
	parent=$(lsblk -n -o PKNAME -p "$1" 2>/dev/null | head -1 || true)
	lsblk -n -d -o SIZE,ROTA "${parent:-$1}" 2>/dev/null |
		awk '{ print $1, ($2 == "1" ? "rotational" : "SSD") }' || true
}

describe_machine() {
	log "describing the machine"
	local data_dir device
	data_dir=$(sql "SHOW data_directory" 2>/dev/null || echo /)
	[[ -d $data_dir ]] || data_dir=/
	device=$(findmnt -n -o SOURCE --target "$data_dir" || echo "?")
	{
		echo "## commit"
		echo "$commit"
		echo "## date"
		date -u +%FT%TZ
		# Only what describes the hardware class. No host name, hypervisor vendor, BIOS, board or product
		# strings, device names or disk models: those can name the hosting provider.
		echo "## kernel"
		kernel_release
		echo "## OS"
		(. /etc/os-release && echo "$PRETTY_NAME")
		echo "## CPU"
		# The vendor and microarchitecture, never the model name: a provider's custom parts name it.
		"$bin" cpu-class
		lscpu | grep -E '^(Architecture|CPU\(s\)|Thread\(s\) per core|Core\(s\) per socket|Socket\(s\)):'
		echo "## memory"
		free -g | awk '/^Mem:/ { print $2 " GiB" }'
		echo "## data disk"
		data_disk "$device"
		echo "## PostgreSQL"
		sql "SELECT version()"
		echo "## PostgreSQL settings not at their default"
		sql "SELECT name || ' = ' || current_setting(name) || ' (' || source || ')' FROM pg_settings
		     WHERE source NOT IN ('default', 'override', 'client', 'session') ORDER BY name"
	} >"$out/machine.txt" 2>&1

	local settings disk
	settings=$(sql "SELECT coalesce(json_object_agg(name, current_setting(name) ORDER BY name), '{}')
	                FROM pg_settings WHERE source NOT IN ('default', 'override', 'client', 'session')")
	disk=$(data_disk "$device")
	jq -n \
		--arg commit "$commit" --argjson dirty "$dirty" --arg date "$(date -u +%FT%TZ)" \
		--argjson quick "$([[ $quick == 1 ]] && echo true || echo false)" \
		--arg cpus "$(nproc)" --arg cpu_class "$("$bin" cpu-class)" \
		--arg memory_gib "$(($(awk '/^MemTotal:/ { print $2 }' /proc/meminfo) / 1048576))" \
		--arg disk "${disk:-?}" --arg kernel "$(kernel_release)" \
		--arg os "$(. /etc/os-release && echo "$PRETTY_NAME")" \
		--arg version "$(sql "SHOW server_version")" --argjson settings "$settings" \
		--arg client "$( ((managed)) && echo "pges-bench on the same machine, over the Unix socket" || echo "an external server")" \
		--arg standby "$( ((managed)) && echo "a second cluster on the same machine, only during sync-replica" || echo "${PGES_BENCH_STANDBY:-none}")" \
		'{commit: $commit, dirty: $dirty, date: $date, quick: $quick,
		  machine: {cpus: ($cpus | tonumber), cpu_class: $cpu_class, memory_gib: ($memory_gib | tonumber),
		            disk: $disk, os: $os, kernel: $kernel},
		  postgres: {version: $version, settings: $settings},
		  client: $client, standby: $standby}' >"$out/machine.json"
}

# Each step's arguments: the published run's, or tiny ones with --quick. A step whose command this
# pges-bench lacks is skipped.
scale_streams=${PGES_BENCH_SCALE_STREAMS:-$( ((quick)) && echo 2000 || echo 100000000)}
declare -A full=(
	[append]="append --concurrency 16 --duration 60s --warmup 5s"
	[sequencer]="sequencer --duration 60s --backlog 200000"
	[outbox-notify]="outbox-notify --duration 30s"
	[read]="read --events 1000000 --duration 30s"
	[partitions]="partitions --duration 30s"
	[wake]="wake --subscriptions 1,100 --duration 30s"
	[gap-free]="gap-free --writers 1,4,16,64 --events-per-commit 1,10 --duration 10s --warmup 2s --repeats 3"
	[gap-free-paced]="gap-free --writers 16 --events-per-commit 1 --rate 250,1000,2500,20000:overload --duration 10s --warmup 2s --repeats 3"
	[gap-free-long]="gap-free --writers 16 --events-per-commit 1 --rate 1000 --duration 15s --warmup 2s --long-transaction 5s --repeats 3"
	[command]="command --concurrency 1,4,16,64 --streams 1000 --length 200 --duration 10s --warmup 2s"
	[run-pg]="run-pg --events 1000000 --batch-sizes 16,256,1024 --shards 4 --lag-batch-size 256 --rate 2000 --concurrency 16 --duration 30s --warmup 5s --streams 10000"
	[retention-load]="retention-load --days 30 --events 1000000 --runs 5 --rate 1000 --load-rate 500 --concurrency 8 --streams 10000 --load-streams 100 --length 20 --duration 30s --warmup 5s"
	[sync-replica]="sync-replica --standby-host same-host --payloads 100,4000 --duration 60s --backlog 100000"
	[failover]="failover"
	[scale-fill]="scale fill --streams $scale_streams --workers $(($(nproc) * 3 / 4)) --stream-workers 4"
	[scale-append]="scale append --concurrency 1,16,64 --duration 60s"
	[scale-append-new]="scale append --streams new --concurrency 1,16,64 --duration 60s"
	[scale-load]="scale load --concurrency 1,16 --duration 30s"
	[scale-catch-up]="scale catch-up --scope store --from 0.5 --duration 60s"
	[scale-drain]="scale drain --commits 500000"
	[scale-retention]="scale retention --category jobs --keep-days 7"
)
declare -A tiny=(
	[append]="append --streams 1000 --concurrency 4 --duration 1s --warmup 200ms"
	[sequencer]="sequencer --concurrency 2 --rate 200 --duration 1s --backlog 500 --streams 200"
	[outbox-notify]="outbox-notify --concurrency 1,4 --duration 500ms --streams 100 --warmup 200ms"
	[read]="read --events 2000 --lengths 10,100 --load-streams 3 --duration 500ms --warmup 200ms"
	[partitions]="partitions --leaves 3,10 --events 2000 --streams 50 --readers 2 --duration 500ms"
	[wake]="wake --subscriptions 2 --rate 200 --concurrency 4 --duration 1s --warmup 200ms"
	[gap-free]="gap-free --writers 2 --events-per-commit 1 --duration 500ms --warmup 100ms --streams 100 --repeats 2 --settle 0s"
	[gap-free-paced]="gap-free --writers 2 --events-per-commit 1 --rate 250,1000,20000:overload --duration 500ms --warmup 100ms --streams 100 --settle 0s"
	[gap-free-long]="gap-free --writers 2 --events-per-commit 1 --rate 1000 --duration 1500ms --warmup 100ms --streams 100 --long-transaction 1s --settle 0s"
	[command]="command --concurrency 1,4 --streams 20 --length 150 --duration 500ms --warmup 100ms"
	[run-pg]="run-pg --events 2000 --batch-sizes 16,256 --shards 2 --lag-batch-size 64 --rate 200 --concurrency 4 --duration 1s --warmup 200ms --streams 200"
	[retention-load]="retention-load --days 6 --events 2000 --runs 2 --rate 100 --load-rate 50 --concurrency 2 --streams 100 --load-streams 5 --length 5 --duration 1s --warmup 200ms"
	[sync-replica]="sync-replica --standby-host same-host --rounds 1 --rate 200 --concurrency 2 --duration 1s --backlog 200 --streams 100"
	[failover]="failover --shards 1,2 --rate 200 --concurrency 2 --streams 100 --before 500ms --after 2s --sequencer-lease 1s --subscription-lease 1s --acquire-interval 100ms"
	[scale-fill]="scale fill --streams $scale_streams --months 3 --days 5 --chunk 300 --log-window 700"
	[scale-append]="scale append --concurrency 2 --duration 300ms --warmup 100ms --sample 50"
	[scale-append-new]="scale append --streams new --concurrency 2 --duration 300ms --warmup 100ms"
	[scale-load]="scale load --category audit --concurrency 2 --duration 300ms --warmup 100ms"
	[scale-catch-up]="scale catch-up --scope store --from 0 --duration 60s"
	[scale-drain]="scale drain --commits 300 --limit 60s"
	[scale-retention]="scale retention --category jobs --keep-days 1"
)
scale_steps="scale-fill scale-append scale-append-new scale-load scale-catch-up scale-drain scale-retention"
default_steps="append sequencer outbox-notify read partitions wake gap-free gap-free-paced gap-free-long command run-pg retention-load sync-replica failover $scale_steps"

steps=()
for step in ${PGES_BENCH_COMMANDS:-$default_steps}; do
	for name in ${step//,/ }; do
		if [[ $name == scale ]]; then
			# shellcheck disable=SC2206
			steps+=($scale_steps)
		elif [[ -v "full[$name]" ]]; then
			steps+=("$name")
		else
			die "unknown step $name"
		fi
	done
done

failed=()
skipped=()

# Runs one step into <step>.jsonl, unless that file exists. A failing pges-bench is collected, not fatal; a
# failing setup around it (the standby, psql) stops the run, and the EXIT trap removes the standby.
run_step() {
	local step=$1 variable args
	variable="PGES_BENCH_ARGS_${step^^}"
	variable=${variable//-/_}
	if [[ -n ${!variable:-} ]]; then
		# The command words of the step (up to its first option), then the replacement options.
		args="$(awk '{ for (i = 1; i <= NF && $i !~ /^--/; i++) printf "%s ", $i }' <<<"${full[$step]}")${!variable}"
	elif ((quick)); then
		args=${tiny[$step]}
	else
		args=${full[$step]}
	fi

	if [[ -s $out/$step.jsonl ]] && ((!force)); then
		log "$step: done before, skipped"
		return 0
	fi
	local command=${args%% *}
	if ! "$bin" "$command" --help >/dev/null 2>&1; then
		log "$step: this pges-bench has no command $command, skipped"
		skipped+=("$step")
		return 0
	fi

	case $step in
	sync-replica)
		if ((managed)); then
			standby_up
		elif [[ ${PGES_BENCH_STANDBY:-} != external ]]; then
			log "$step: needs a standby; set PGES_BENCH_STANDBY=external if the server has one; skipped"
			skipped+=("$step")
			return 0
		fi
		;;
	gap-free-paced)
		# One more rate, comparable by construction: 70% of the slowest correct reader arm's closed-loop maximum,
		# from this run's gap-free step at the same writers and one event per commit.
		local writers capacity
		writers=$(grep -oP -- '--writers \K[0-9]+' <<<"$args" || echo 16)
		if [[ -s $out/gap-free.jsonl ]]; then
			capacity=$(jq -s --argjson writers "$writers" '
				[.[] | select(.bench == "gap-free" and .throughput == "delivered" and .correct == true and .target_rate == 0
				              and .writers == $writers and .events_per_commit == 1 and .commits_per_s != null)
				     | .commits_per_s]
				| if length == 0 then empty else (min * 0.7 | floor) end' "$out/gap-free.jsonl")
		fi
		if [[ -n ${capacity:-} && $capacity -gt 0 ]]; then
			args="$args --rate $capacity:capacity"
		else
			log "$step: no closed-loop gap-free result at $writers writers, so no capacity rate"
		fi
		;;
	scale-fill)
		# A fill that failed halfway leaves a database a new fill cannot use; it is this script's own.
		sql "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = 'pges_scale' AND NOT active" >/dev/null
		sql "DROP DATABASE IF EXISTS pges_scale WITH (FORCE)" >/dev/null
		;;
	esac

	log "$step: pges-bench $args"
	# The URL stays out of the results: it may hold a password.
	echo "pges-bench --database-url \"\$DATABASE_URL\" $args" >"$out/$step.cmd"
	local status=0
	# shellcheck disable=SC2086
	as_client "$bin" --database-url "$url" $args >"$out/$step.jsonl.partial" 2>"$out/$step.log" || status=$?

	case $step in
	sync-replica) standby_down ;;
	scale-fill)
		if ((status == 0)); then
			# Drain and retention check that the writer role caps its transactions; only in this database.
			sql "ALTER ROLE CURRENT_USER IN DATABASE pges_scale SET transaction_timeout = '1h'" >/dev/null
			sql "SELECT 'pges_scale: ' || pg_size_pretty(pg_database_size('pges_scale'))" >>"$out/$step.log"
		fi
		;;
	scale-drain)
		# drain leaves its slot behind; it would hold WAL for the rest of the run.
		sql "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = 'pges_scale' AND NOT active" >/dev/null
		;;
	esac

	if ((status == 0)); then
		mv "$out/$step.jsonl.partial" "$out/$step.jsonl"
		log "$step: done"
	else
		log "$step: failed with status $status; see $out/$step.log"
		failed+=("$step")
	fi
}

on_exit() {
	local status=$?
	if ((managed)) && [[ -d $standby_dir ]]; then
		standby_down || true
	fi
	exit "$status"
}

main() {
	preflight
	install_packages
	build
	configure
	mkdir -p "$out"
	trap on_exit EXIT
	standby_down
	describe_machine
	# Earlier runs' steps stay listed, so retrying one step keeps the others on the page.
	touch "$out/steps.txt"
	for step in "${steps[@]}"; do
		grep -qxF "$step" "$out/steps.txt" || echo "$step" >>"$out/steps.txt"
	done

	for step in "${steps[@]}"; do
		run_step "$step"
	done

	local page=$repo/docs/benchmarks.md
	((quick)) && page=$out/benchmarks.md
	"$bin" report "$out" --output "$page"
	log "results in $out; page written to $page"
	((${#skipped[@]} == 0)) || log "skipped: ${skipped[*]}"
	if ((${#failed[@]})); then
		log "failed: ${failed[*]}; run bench/run.sh again to retry them"
		exit 1
	fi
}

main
