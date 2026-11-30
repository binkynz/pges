//! `pges-bench report`: turns a results directory of `bench/run.sh` into the Markdown page
//! `docs/benchmarks.md`.
//!
//! The directory holds `machine.json` (the machine, the PostgreSQL version and settings), `steps.txt` (the
//! steps in the order they ran), and for each step `<step>.cmd` (the exact command) and `<step>.jsonl` (its
//! JSON lines, the environment first). Each step becomes a section with its command and a table: one row
//! per result and latency, with the result's throughput, its p50, p99 and max latency, and a few other
//! results such as takeover times. Every other field shows only in the raw JSON lines.

use std::{
    fmt::Write as _,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde_json::{Map, Value};

/// Options of `pges-bench report`.
#[derive(Debug, Clone, clap::Args)]
pub struct Args {
    /// The results directory, `bench/results/<commit>`. Without it, the page says results are pending.
    pub dir: Option<PathBuf>,
    /// Where to write the page; stdout without it.
    #[arg(long)]
    pub output: Option<PathBuf>,
}

/// Writes the page for `args.dir`, or the pending page without one.
pub fn run(args: &Args) -> Result<()> {
    let page = match &args.dir {
        Some(dir) => render(dir)?,
        None => pending(),
    };
    match &args.output {
        Some(output) => {
            std::fs::write(output, page).with_context(|| format!("writing {}", output.display()))?
        }
        None => print!("{page}"),
    }

    Ok(())
}

/// The page before any published run.
pub fn pending() -> String {
    let mut page = String::new();
    page.push_str(TITLE);
    page.push_str(
        "Results are pending: no run is published. `bench/run.sh` produces them on a dedicated \
         machine, and `pges-bench report` writes this page from them \
         ([Published run](../bench/README.md#published-run)).\n\n\
         Each section will give the exact command, the commit, the machine, the PostgreSQL version and \
         settings, and whether a standby was synchronous. Its table will give each case's throughput, \
         its p50, p99 and max latency, and results such as takeover times and missing events.\n\n",
    );
    page.push_str(NOT_SHOWN);
    page
}

/// The page for the results in `dir`.
pub fn render(dir: &Path) -> Result<String> {
    let machine = read_json(&dir.join("machine.json"))?;
    let commit = text(&machine, &["commit"]);
    let folder = dir.file_name().map_or_else(
        || commit.clone(),
        |name| name.to_string_lossy().into_owned(),
    );

    let mut page = String::new();
    page.push_str(TITLE);
    let _ = write!(
        page,
        "Results of `bench/run.sh` at commit `{commit}`, run on {date}. `pges-bench report` wrote this \
         page from the raw results in [`bench/results/{folder}/`](../bench/results/{folder}/); do not \
         edit it by hand. [Published run](../bench/README.md#published-run) says how to reproduce it.\n\n\
         The numbers describe one machine and one configuration. They are a baseline to compare changes \
         against, not targets.\n\n",
        date = text(&machine, &["date"]),
    );
    if machine["quick"].as_bool() == Some(true) {
        page.push_str(
            "**This is a `--quick` dry run at tiny sizes: its numbers mean nothing.**\n\n",
        );
    }
    setup(&mut page, &machine);

    for step in steps(dir)? {
        section(&mut page, dir, &step, &commit)?;
    }
    page.push_str(NOT_SHOWN);

    Ok(page)
}

const TITLE: &str = "# Benchmarks\n\n";

/// What the published numbers leave out; the same on the pending page and every generated one.
pub const NOT_SHOWN: &str = "\
## What these numbers do not show

- Variance. Each scenario ran once, on one machine. Another run, or another machine of the same type, \
gives other numbers.
- A network. The benchmark client runs on the database's machine and connects over the Unix socket, so \
it adds no network round trip and competes with the server for CPU.
- A remote standby. Unless a section says otherwise, the `sync-replica` standby runs on the same machine. \
Its synchronous commits wait for a local flush, not a network round trip, and it competes for CPU and disk.
- Months of use. The runs last seconds to minutes. Bloat, autovacuum on large tables, months of partitions, \
backups and WAL archiving are absent, except for what `scale fill` generates.
- A live history. `scale fill` writes rows in bulk, not through appends, so its tables have no dead tuples \
or HOT chains.
- Real data. Events are synthetic, of fixed sizes, spread uniformly over random streams. Real workloads \
have hot streams, skew and larger payloads.
- Host or database failures. `failover` stops a task inside one process while PostgreSQL stays up. It \
shows neither a lost host, a network partition, nor a promoted standby.
- Delivery to remote subscribers, except in `wake`. The sequencer lag ends at the in-process watch.
- TLS, a connection pooler, or other work on the server.
";

fn setup(page: &mut String, machine: &Value) {
    page.push_str("## Setup\n\n| | |\n|---|---|\n");
    let rows = [
        ("Commit", format!("`{}`", text(machine, &["commit"]))),
        (
            "Machine",
            format!(
                "{} CPUs ({}), {} GiB RAM",
                text(machine, &["machine", "cpus"]),
                text(machine, &["machine", "cpu_class"]),
                text(machine, &["machine", "memory_gib"]),
            ),
        ),
        ("Data disk", text(machine, &["machine", "disk"])),
        (
            "OS",
            format!(
                "{}, kernel {}",
                text(machine, &["machine", "os"]),
                text(machine, &["machine", "kernel"])
            ),
        ),
        ("PostgreSQL", text(machine, &["postgres", "version"])),
        ("Client", text(machine, &["client"])),
        ("Standby", text(machine, &["standby"])),
    ];
    for (name, value) in rows {
        let _ = writeln!(page, "| {name} | {} |", cell(&value));
    }
    page.push('\n');

    if let Some(settings) = machine["postgres"]["settings"].as_object() {
        page.push_str(
            "PostgreSQL settings that differ from the defaults (`machine.txt` has the machine's full \
             description):\n\n| Setting | Value |\n|---|---|\n",
        );
        for (name, value) in settings {
            let _ = writeln!(page, "| `{name}` | {} |", cell(&scalar(value)));
        }
        page.push('\n');
    }
}

fn section(page: &mut String, dir: &Path, step: &str, commit: &str) -> Result<()> {
    let _ = writeln!(page, "## {step}\n");
    let command =
        std::fs::read_to_string(dir.join(format!("{step}.cmd"))).unwrap_or_else(|_| "?".to_owned());
    let _ = writeln!(page, "```sh\n{}\n```\n", command.trim());

    let path = dir.join(format!("{step}.jsonl"));
    let Ok(lines) = std::fs::read_to_string(&path) else {
        page.push_str("No results: the step did not run or failed.\n\n");
        return Ok(());
    };
    let mut records = Vec::new();
    for (number, line) in lines.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let record: Value = serde_json::from_str(line)
            .with_context(|| format!("{}, line {}", path.display(), number + 1))?;
        records.push(record);
    }

    let environment = records
        .iter()
        .find(|record| record["bench"] == "environment");
    let server = environment.map_or_else(String::new, |environment| {
        environment["server"]
            .as_object()
            .map(|settings| {
                settings
                    .iter()
                    .map(|(name, value)| format!("{name}={}", scalar(value)))
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default()
    });
    let replication = replication(environment, &records);
    let _ = writeln!(
        page,
        "Commit `{commit}`. Replication: {replication}. Server: {}.\n",
        cell(&server)
    );

    let rows: Vec<[String; 7]> = records
        .iter()
        .filter(|record| record["bench"] != "environment")
        .flat_map(rows)
        .collect();
    if rows.is_empty() {
        page.push_str("No results.\n\n");
        return Ok(());
    }
    page.push_str("| Case | Measure | Throughput | p50 ms | p99 ms | max ms | Other results |\n");
    page.push_str("|---|---|---:|---:|---:|---:|---|\n");
    for row in rows {
        let cells: Vec<String> = row.iter().map(|value| cell(value)).collect();
        let _ = writeln!(page, "| {} |", cells.join(" | "));
    }
    page.push('\n');

    Ok(())
}

/// Whether commits waited for a standby, from the server's settings or, for `sync-replica`, each result.
fn replication(environment: Option<&Value>, records: &[Value]) -> String {
    let modes: Vec<String> = records
        .iter()
        .filter(|record| record["bench"] == "sync-replica")
        .filter_map(|record| {
            Some(format!(
                "{} (standby on {})",
                record["mode"].as_str()?,
                record["standby"]["host"].as_str().unwrap_or("?")
            ))
        })
        .collect();
    if !modes.is_empty() {
        let mut modes = modes;
        modes.dedup();
        return format!("per row: {}", modes.join(", "));
    }

    let names = environment
        .and_then(|environment| environment["server"]["synchronous_standby_names"].as_str());
    match names {
        Some("") => "no synchronous standby".to_owned(),
        Some(names) => format!("synchronous standby `{names}`"),
        None => "not recorded".to_owned(),
    }
}

/// Fields whose number describes the case, not a result.
const CASE_NUMBERS: &[&str] = &[
    "batch",
    "batch_size",
    "concurrency",
    "events_per_commit",
    "leaves",
    "length",
    "long_transaction_s",
    "payload_bytes",
    "poll_interval_ms",
    "readers",
    "repeats",
    "shards",
    "subscriptions",
    "target_rate",
    "writers",
];

/// Throughput fields, most telling first.
const THROUGHPUTS: &[&str] = &[
    "events_per_s",
    "appended_events_per_s",
    "delivered_events_per_s",
    "sequenced_events_per_s",
    "appends_per_s",
    "calls_per_s",
    "loads_per_s",
    "reads_per_s",
    "drain_events_per_s",
    "drain_commits_per_s",
];

/// Results that are neither a latency nor the throughput, shown in the last column of a record's first row.
const OTHER_RESULTS: &[&str] = &[
    "commits_per_s",
    "events_per_s_min",
    "events_per_s_max",
    "append_rate_events_per_s",
    "catch_up_seconds",
    "visible_during_writes",
    "sequenced_events_per_s",
    "drain_events_per_s",
    "stop_seconds",
    "takeover_seconds",
    "first_new_seconds",
    "gap_seconds",
    "missing",
    "duplicates",
    "unknown",
    "out_of_order",
    "gaps",
    "real_time_violations",
    "correct",
    "sustained",
    "server_cpu_cores",
    "client_cpu_cores",
    "total_cpu_cores",
    "failed_runs",
    "recovering",
    "errors",
];

/// One table row per latency of `record`, or one row without latencies.
fn rows(record: &Value) -> Vec<[String; 7]> {
    let Some(fields) = record.as_object() else {
        return Vec::new();
    };
    let case = case(fields);
    let throughput = THROUGHPUTS
        .iter()
        .find_map(|name| Some((*name, fields.get(*name)?.as_f64()?)))
        .or_else(|| {
            fields
                .iter()
                .find(|(name, _)| name.ends_with("_per_s"))
                .and_then(|(name, value)| Some((name.as_str(), value.as_f64()?)))
        })
        .map_or_else(
            || "-".to_owned(),
            |(name, value)| {
                format!(
                    "{value:.0} {}/s",
                    name.trim_end_matches("_per_s").replace('_', " ")
                )
            },
        );

    let other = other_results(fields);
    // A run that fell behind its target measured a growing queue: its latencies are not steady-state.
    let measure_suffix = match fields.get("sustained") {
        Some(Value::Bool(false)) => " (not sustained: not steady-state)",
        _ => "",
    };

    let mut latencies: Vec<[String; 7]> = fields
        .iter()
        .filter(|(_, value)| value.get("p50_us").is_some())
        .map(|(name, latency)| {
            [
                case.clone(),
                format!("{}{measure_suffix}", name.replace('_', " ")),
                throughput.clone(),
                millis(&latency["p50_us"]),
                millis(&latency["p99_us"]),
                millis(&latency["max_us"]),
                String::new(),
            ]
        })
        .collect();
    let Some(first) = latencies.first_mut() else {
        return vec![[
            case,
            "-".to_owned(),
            throughput,
            "-".to_owned(),
            "-".to_owned(),
            "-".to_owned(),
            other,
        ]];
    };
    first[6] = other;

    latencies
}

/// Benchmarks whose every field the page shows: their main results are not latencies.
const EVERY_FIELD: &[&str] = &["failover", "sync-replica"];

/// The results of `fields` besides its case, throughput and latencies, as `name=value`; fractions get two
/// decimals. Every field for [`EVERY_FIELD`] benchmarks (a nested object's as `object.field`), else the
/// [`OTHER_RESULTS`] it has.
fn other_results(fields: &Map<String, Value>) -> String {
    let every = fields
        .get("bench")
        .and_then(Value::as_str)
        .is_some_and(|bench| EVERY_FIELD.contains(&bench));
    let mut shown: Vec<(String, &Value)> = Vec::new();
    if every {
        for (name, value) in fields {
            match value {
                Value::String(_) | Value::Null => {}
                Value::Object(object) if object.contains_key("p50_us") => {}
                Value::Object(object) if name != "variant" => {
                    for (key, inner) in object {
                        shown.push((format!("{name}.{key}"), inner));
                    }
                }
                Value::Object(_) => {}
                _ if CASE_NUMBERS.contains(&name.as_str()) => {}
                _ => shown.push((name.clone(), value)),
            }
        }
    } else {
        for name in OTHER_RESULTS {
            if let Some(value) = fields.get(*name) {
                shown.push(((*name).to_owned(), value));
            }
        }
    }

    shown
        .into_iter()
        .filter_map(|(name, value)| {
            let text = match value {
                Value::Null => return None,
                Value::Number(number) if number.is_f64() => format!("{:.2}", number.as_f64()?),
                other => scalar(other),
            };
            Some(format!("{name}={text}"))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The fields that tell `fields` apart from the other results of its step.
fn case(fields: &Map<String, Value>) -> String {
    let mut parts = Vec::new();
    for (name, value) in fields {
        match (name.as_str(), value) {
            ("bench" | "first_error", _) => {}
            (_, Value::String(text)) => parts.push(format!("{name}={text}")),
            ("variant", Value::Object(variant)) => {
                for (key, value) in variant {
                    parts.push(format!("{key}={}", scalar(value)));
                }
            }
            (_, Value::Number(number)) if CASE_NUMBERS.contains(&name.as_str()) => {
                parts.push(format!("{name}={number}"));
            }
            _ => {}
        }
    }

    if parts.is_empty() {
        "-".to_owned()
    } else {
        parts.join(", ")
    }
}

/// The steps of `dir`: those in `steps.txt`, in order, else every `.jsonl` file by name.
fn steps(dir: &Path) -> Result<Vec<String>> {
    if let Ok(listed) = std::fs::read_to_string(dir.join("steps.txt")) {
        let mut steps: Vec<String> = Vec::new();
        for step in listed
            .lines()
            .map(str::trim)
            .filter(|step| !step.is_empty())
        {
            if !steps.iter().any(|known| known == step) {
                steps.push(step.to_owned());
            }
        }
        return Ok(steps);
    }

    let mut steps = Vec::new();
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "jsonl")
            && let Some(stem) = path.file_stem()
        {
            steps.push(stem.to_string_lossy().into_owned());
        }
    }
    steps.sort();

    Ok(steps)
}

fn read_json(path: &Path) -> Result<Value> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

/// The value at `path` in `value` as text; `?` when it is missing.
fn text(value: &Value, path: &[&str]) -> String {
    let found = path.iter().try_fold(value, |value, key| value.get(*key));
    match found {
        Some(Value::Null) | None => "?".to_owned(),
        Some(found) => scalar(found),
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Microseconds as milliseconds with two decimals.
fn millis(micros: &Value) -> String {
    micros.as_f64().map_or_else(
        || "-".to_owned(),
        |micros| format!("{:.2}", micros / 1000.0),
    )
}

/// `value` safe inside a Markdown table cell.
fn cell(value: &str) -> String {
    value.replace('|', "\\|").replace('\n', " ")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_record_gives_one_row_per_latency() {
        let record = json!({
            "bench": "sequencer",
            "source": "logical",
            "payload_bytes": 100,
            "events": 5000,
            "appended_events_per_s": 1999.6,
            "append_latency": { "count": 5000, "p50_us": 1500, "p99_us": 4000, "p999_us": 9000, "max_us": 12000 },
            "lag": { "count": 5000, "p50_us": 800, "p99_us": 2500, "p999_us": 3000, "max_us": 7100 },
            "recovering": 0,
            "first_error": null,
        });

        let rows = rows(&record);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], "payload_bytes=100, source=logical");
        assert_eq!(rows[0][1], "append latency");
        assert_eq!(rows[0][2], "2000 appended events/s");
        assert_eq!(rows[0][3..6], ["1.50", "4.00", "12.00"]);
        assert_eq!(rows[1][1], "lag");
        assert_eq!(rows[1][5], "7.10");
        assert_eq!(rows[0][6], "recovering=0");
        assert_eq!(rows[1][6], "");
    }

    #[test]
    fn a_gap_free_record_shows_its_check() {
        let record = json!({
            "bench": "gap-free",
            "arm": "watermark",
            "source": null,
            "writers": 16,
            "events_per_commit": 10,
            "commits_per_s": 1234.5,
            "events_per_s": 12345.0,
            "append_latency": { "count": 10, "p50_us": 1000, "p99_us": 2000, "p999_us": 3000, "max_us": 4000 },
            "visibility": { "count": 10, "p50_us": 500, "p99_us": 900, "p999_us": 950, "max_us": 990 },
            "missing": 0,
            "duplicates": 0,
            "unknown": 0,
            "out_of_order": 0,
            "real_time_violations": 0,
            "correct": true,
            "recovering": null,
        });

        let rows = rows(&record);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0][0],
            "arm=watermark, events_per_commit=10, writers=16"
        );
        assert_eq!(rows[0][2], "12345 events/s");
        assert_eq!(
            rows[0][6],
            "commits_per_s=1234.50, missing=0, duplicates=0, unknown=0, out_of_order=0, \
             real_time_violations=0, correct=true"
        );
        assert_eq!(rows[1][1], "visibility");
    }

    #[test]
    fn an_unsustained_record_marks_its_latencies() {
        let record = json!({
            "bench": "gap-free",
            "arm": "frontier-lock",
            "load": "overload",
            "events_per_s": 900.0,
            "append_latency": { "count": 10, "p50_us": 1000, "p99_us": 2000, "p999_us": 3000, "max_us": 4000 },
            "sustained": false,
        });

        let rows = rows(&record);
        assert_eq!(
            rows[0][1],
            "append latency (not sustained: not steady-state)"
        );
        assert!(rows[0][6].contains("sustained=false"), "{:?}", rows[0]);
    }

    #[test]
    fn a_record_without_latency_gives_one_row() {
        let record = json!({ "bench": "scale", "what": "fill", "commits": 1500 });

        assert_eq!(
            rows(&record),
            vec![[
                "what=fill".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
                String::new()
            ]]
        );
    }

    #[test]
    fn a_results_directory_renders() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pges-bench-report-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir)?;
        std::fs::write(
            dir.join("machine.json"),
            json!({
                "commit": "abc1234",
                "date": "2026-01-01T00:00:00Z",
                "quick": false,
                "machine": { "cpus": 16, "cpu_class": "AMD Zen 3", "memory_gib": 62, "disk": "nvme0n1 360G", "os": "Ubuntu 24.04", "kernel": "6.8" },
                "postgres": { "version": "18.1", "settings": { "fsync": "on", "shared_buffers": "16GB" } },
                "client": "same machine, Unix socket",
                "standby": "same machine, only during sync-replica",
            })
            .to_string(),
        )?;
        std::fs::write(dir.join("steps.txt"), "failover\nmissing\n")?;
        std::fs::write(
            dir.join("failover.cmd"),
            "pges-bench failover --rate 1000\n",
        )?;
        std::fs::write(
            dir.join("failover.jsonl"),
            [
                json!({ "bench": "environment", "server": { "synchronous_standby_names": "", "fsync": "on" } }),
                json!({ "bench": "failover", "target": "sequencer", "stop": "crash", "variant": { "source": "logical" }, "appended_events_per_s": 1000.0, "takeover_seconds": 10.512, "missing": null, "lag": { "p50_us": 900, "p99_us": 11_000_000, "max_us": 12_500_000 } }),
            ]
            .map(|line| line.to_string())
            .join("\n"),
        )?;

        let page = render(&dir)?;
        std::fs::remove_dir_all(&dir)?;

        assert!(page.contains("commit `abc1234`"), "{page}");
        assert!(page.contains("| `shared_buffers` | 16GB |"), "{page}");
        assert!(page.contains("pges-bench failover --rate 1000"), "{page}");
        assert!(
            page.contains("Replication: no synchronous standby."),
            "{page}"
        );
        assert!(
            page.contains(
                "| stop=crash, target=sequencer, source=logical | lag | 1000 appended events/s | 0.90 | 11000.00 | 12500.00 | appended_events_per_s=1000.00, takeover_seconds=10.51 |"
            ),
            "{page}"
        );
        assert!(page.contains("## missing\n"), "{page}");
        assert!(
            page.contains("No results: the step did not run or failed."),
            "{page}"
        );
        assert!(page.ends_with(NOT_SHOWN), "{page}");
        Ok(())
    }

    #[test]
    fn the_committed_page_keeps_the_caveats() {
        let page = include_str!("../../docs/benchmarks.md");

        assert!(page.ends_with(NOT_SHOWN), "regenerate docs/benchmarks.md");
    }
}
