//! A private PostgreSQL 18 primary with a streaming hot standby, for tests of replica reads.
//!
//! [`Pair::start`] follows the backend [`server`](crate::server) would use:
//!
//! - Docker (also when `PGES_TEST_DATABASE_URL` names a server, which cannot be cloned): two containers on a
//!   network of their own. The primary's `pg_hba.conf` accepts replication connections; the replica takes
//!   a `pg_basebackup` of it and starts as a hot standby.
//! - The local backend (`pg-up`): two clusters in a temporary directory, started with `initdb`, `pg_ctl` and
//!   `pg_basebackup` from `PATH` (the Nix dev shell has them), listening on unix sockets only.
//!
//! The pair is private to the test: the shared server is never touched. Both servers run with the same
//! settings as the shared one (logical WAL, no fsync). [`Pair::stop`] removes it; a pair dropped without
//! `stop` is removed too, best effort.
//!
//! [`Pair::start_failover`] starts a replica that can take over: it streams through the physical slot
//! `pges_standby` as the role `pges_standby`, and synchronises failover slots (`sync_replication_slots`,
//! `hot_standby_feedback`, `dbname` in `primary_conninfo`). [`Pair::cut_off`] stops its WAL stream while
//! slot synchronisation goes on, and [`Pair::promote`] promotes it.
//!
//! [`Pair::start_synchronous`] starts a production-like pair: `fsync`, `synchronous_commit` and
//! `full_page_writes` on, and a synchronous standby. The replica streams through the physical slot
//! `pges_standby` and is the primary's `synchronous_standby_names`; the slot is also its
//! `synchronized_standby_slots`, so logical decoding sends a commit only once the standby has flushed it.
//! A writer with `synchronous_commit = remote_apply` then stays invisible on the primary while replay is
//! paused ([`Pair::pause_replay`]), although its commit is flushed and decoded.

use std::{path::PathBuf, process::Command, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use sqlx::{Connection, Executor, PgConnection};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use testcontainers_modules::postgres::Postgres;

use pges_postgres::sql::{template, typed, typed::Query as _};

use crate::{Backend, SERVER_ARGS, TestDb, sql, url_parts};

/// A primary and its streaming replica.
pub struct Pair {
    primary: String,
    replica: String,
    servers: Servers,
}

impl Pair {
    /// Starts a primary and a replica of it, and waits until the replica accepts read-only connections.
    pub async fn start() -> Result<Self> {
        Self::start_as(Standby::ReadOnly).await
    }

    /// Starts a primary and a replica that synchronises the primary's failover slots and can be promoted.
    pub async fn start_failover() -> Result<Self> {
        Self::start_as(Standby::Failover).await
    }

    /// Starts a production-like primary and a synchronous standby of it (see the [module](self) docs), and
    /// waits until the primary reports the standby as synchronous.
    pub async fn start_synchronous() -> Result<Self> {
        Self::start_as(Standby::Synchronous).await
    }

    async fn start_as(standby: Standby) -> Result<Self> {
        let pair = match Backend::select()? {
            Backend::Local { .. } => start_local(standby).await?,
            Backend::Docker | Backend::Url(_) => start_docker(standby).await?,
        };
        if standby == Standby::Synchronous {
            pair.synchronous().await?;
        }

        Ok(pair)
    }

    /// The URL of `database` on the primary.
    pub fn primary_url(&self, database: &str) -> Result<String> {
        with_database(&self.primary, database)
    }

    /// The URL of `database` on the replica.
    pub fn replica_url(&self, database: &str) -> Result<String> {
        with_database(&self.replica, database)
    }

    /// Creates `name` on the primary with the shared `pges` migrations applied, and waits until the replica
    /// has it. Removing the pair removes the database.
    pub async fn create_database(&self, name: &str) -> Result<TestDb> {
        let create = sql::statement::CREATE_DATABASE.render(&crate::database(name)?);
        let mut admin = PgConnection::connect(&self.primary_url("postgres")?).await?;
        admin
            .execute(template::text(create.as_str()))
            .await
            .with_context(|| format!("creating {name} on the primary"))?;
        let url = self.primary_url(name)?;
        let mut conn = PgConnection::connect(&url).await?;
        crate::apply_pges(&mut conn).await?;
        conn.close().await?;
        self.caught_up().await?;

        Ok(TestDb::existing(name, url))
    }

    /// Waits until the replica has replayed everything the primary had written when it was called.
    pub async fn caught_up(&self) -> Result<()> {
        let mut primary = PgConnection::connect(&self.primary_url("postgres")?).await?;
        let lsn = sql::statement::insert_lsn::Query::fixed()
            .bind(sql::statement::insert_lsn::Params {})
            .fetch_one(&mut primary)
            .await?
            .lsn;
        let target: typed::PgLsn = lsn.parse()?;
        let mut replica = PgConnection::connect(&self.replica_url("postgres")?).await?;

        tokio::time::timeout(WAIT_TIMEOUT, async {
            loop {
                let reached = sql::statement::replayed::Query::fixed()
                    .bind(sql::statement::replayed::Params { lsn: target })
                    .fetch_one(&mut replica)
                    .await?
                    .reached;
                if reached == Some(true) {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(WAIT_POLL).await;
            }
        })
        .await
        .with_context(|| format!("waiting for the replica to replay {lsn}"))?
    }

    /// Pauses WAL replay on the replica: it keeps receiving WAL but shows nothing new until
    /// [`Pair::resume_replay`].
    pub async fn pause_replay(&self) -> Result<()> {
        self.on_replica(&sql::statement::PAUSE_REPLAY).await
    }

    /// Resumes WAL replay on the replica.
    pub async fn resume_replay(&self) -> Result<()> {
        self.on_replica(&sql::statement::RESUME_REPLAY).await
    }

    /// Stops the WAL stream to a replica started with [`Pair::start_failover`]: its role loses
    /// `REPLICATION` and its walsender is ended, so it receives nothing more. Its slot synchronisation goes
    /// on, so it keeps copying the primary's failover slots as far as the WAL it has.
    pub async fn cut_off(&self) -> Result<()> {
        let mut primary = PgConnection::connect(&self.primary_url("postgres")?).await?;
        primary.execute(sql::statement::CUT_OFF.sql()).await?;
        sql::statement::end_stream::Query::fixed()
            .bind(sql::statement::end_stream::Params {})
            .fetch_all(&mut primary)
            .await?;

        Ok(())
    }

    /// Promotes the replica and waits until it accepts writes.
    pub async fn promote(&self) -> Result<()> {
        let mut replica = PgConnection::connect(&self.replica_url("postgres")?).await?;
        let promoted = sql::statement::promote::Query::fixed()
            .bind(sql::statement::promote::Params {})
            .fetch_one(&mut replica)
            .await?
            .promoted;
        ensure!(promoted == Some(true), "the replica was not promoted");

        Ok(())
    }

    /// Stops and removes both servers.
    pub async fn stop(mut self) -> Result<()> {
        match std::mem::replace(&mut self.servers, Servers::Stopped) {
            Servers::Docker { primary, replica } => {
                replica.rm().await?;
                primary.rm().await?;
                Ok(())
            }
            Servers::Local { dir } => {
                tokio::task::spawn_blocking(move || remove_local(&dir)).await?
            }
            Servers::Stopped => Ok(()),
        }
    }

    /// Waits until the primary reports its standby as synchronous.
    async fn synchronous(&self) -> Result<()> {
        let mut primary = PgConnection::connect(&self.primary_url("postgres")?).await?;

        tokio::time::timeout(WAIT_TIMEOUT, async {
            loop {
                let synchronous = sql::statement::synchronous::Query::fixed()
                    .bind(sql::statement::synchronous::Params {})
                    .fetch_one(&mut primary)
                    .await?
                    .synchronous;
                if synchronous == Some(true) {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(WAIT_POLL).await;
            }
        })
        .await
        .context("waiting for the standby to become synchronous")?
    }

    async fn on_replica(&self, statement: &template::Statement) -> Result<()> {
        let mut replica = PgConnection::connect(&self.replica_url("postgres")?).await?;
        replica.execute(statement.sql()).await?;

        Ok(())
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        // Containers remove themselves when dropped; local clusters are stopped and deleted here.
        if let Servers::Local { dir } = std::mem::replace(&mut self.servers, Servers::Stopped)
            && let Err(error) = remove_local(&dir)
        {
            eprintln!(
                "pges-testing: removing the replica pair in {}: {error:#}",
                dir.display()
            );
        }
    }
}

impl std::fmt::Debug for Pair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pair")
            .field("primary", &self.primary)
            .field("replica", &self.replica)
            .finish_non_exhaustive()
    }
}

/// What the replica is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standby {
    /// Replica reads.
    ReadOnly,
    /// Taking over: it synchronises failover slots and can be cut off and promoted.
    Failover,
    /// A production-like pair with a synchronous standby.
    Synchronous,
}

impl Standby {
    /// Whether the replica streams through the physical slot `pges_standby` as the role `pges_standby`.
    fn uses_slot(self) -> bool {
        matches!(self, Self::Failover | Self::Synchronous)
    }

    /// The primary's settings.
    fn primary_args(self) -> Vec<&'static str> {
        match self {
            Self::ReadOnly | Self::Failover => SERVER_ARGS.to_vec(),
            Self::Synchronous => [PRODUCTION_ARGS, SYNCHRONOUS_PRIMARY_ARGS].concat(),
        }
    }

    /// The replica's settings. It needs at least the primary's `max_connections` and `max_wal_senders`.
    fn replica_args(self) -> Vec<&'static str> {
        match self {
            Self::ReadOnly => SERVER_ARGS.to_vec(),
            Self::Failover => [SERVER_ARGS, FAILOVER_ARGS].concat(),
            Self::Synchronous => [PRODUCTION_ARGS, SYNCHRONOUS_REPLICA_ARGS].concat(),
        }
    }
}

/// The physical slot and the role of a failover replica, as `replica/create_standby_role.sql` creates it.
const STANDBY_ROLE: &str = "pges_standby";
const STANDBY_PASSWORD: &str = "pges_standby";

/// Settings a failover replica needs to synchronise slots, besides the shared ones.
const FAILOVER_ARGS: &[&str] = &[
    "-c",
    "sync_replication_slots=on",
    "-c",
    "hot_standby_feedback=on",
];

/// Durable settings, as in production: the shared ones turn these off for speed.
const PRODUCTION_ARGS: &[&str] = &[
    "-c",
    "wal_level=logical",
    "-c",
    "max_replication_slots=64",
    "-c",
    "max_wal_senders=64",
    "-c",
    "max_connections=300",
    "-c",
    "fsync=on",
    "-c",
    "synchronous_commit=on",
    "-c",
    "full_page_writes=on",
];

/// The replica, by its `cluster_name`, is the synchronous standby, and logical decoding waits for its slot.
/// Sessions that must not wait for a standby that is not there yet (the setup's `CREATE ROLE`) set
/// `synchronous_commit = local`.
const SYNCHRONOUS_PRIMARY_ARGS: &[&str] = &[
    "-c",
    "synchronous_standby_names=pges_standby",
    "-c",
    "synchronized_standby_slots=pges_standby",
];

/// The replica's walreceiver reports `cluster_name` as its `application_name`.
const SYNCHRONOUS_REPLICA_ARGS: &[&str] = &[
    "-c",
    "cluster_name=pges_standby",
    "-c",
    "hot_standby_feedback=on",
];

enum Servers {
    Docker {
        primary: Box<ContainerAsync<Postgres>>,
        replica: Box<ContainerAsync<GenericImage>>,
    },
    Local {
        dir: PathBuf,
    },
    Stopped,
}

/// Run by the primary's entrypoint on first start: the image's `pg_hba.conf` accepts replication
/// connections only from inside the container.
const ALLOW_REPLICATION: &str =
    "echo 'host replication all all trust' >> \"$PGDATA/pg_hba.conf\"\n";

/// How long [`Pair::caught_up`] waits for replay, and the setup for the standby to become synchronous:
/// generous, for a loaded CI runner.
const WAIT_TIMEOUT: Duration = Duration::from_secs(30);

/// The pause between checks of the replica's progress.
const WAIT_POLL: Duration = Duration::from_millis(10);

/// How long the replica container may take to start: it takes a `pg_basebackup` of the primary first.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);

const LOCAL_PRIMARY_PORT: u16 = 54401;
const LOCAL_REPLICA_PORT: u16 = 54402;

async fn start_docker(standby: Standby) -> Result<Pair> {
    let id = uuid::Uuid::now_v7().simple().to_string();
    let network = format!("pges-test-replica-{id}");
    let primary_name = format!("pges-test-primary-{id}");
    let mut init = ALLOW_REPLICATION.to_owned();
    if standby.uses_slot() {
        init.push_str(&format!(
            "PGOPTIONS='-c synchronous_commit=local' psql -v ON_ERROR_STOP=1 -U postgres -c \"{}\"\n",
            sql::statement::CREATE_STANDBY_ROLE.sql()
        ));
    }
    let primary = Postgres::default()
        .with_tag("18")
        .with_cmd(standby.primary_args())
        .with_copy_to(
            "/docker-entrypoint-initdb.d/allow-replication.sh",
            init.into_bytes(),
        )
        .with_network(&network)
        .with_container_name(&primary_name)
        .start()
        .await
        .context("starting the primary container (is Docker running?)")?;

    // pg_basebackup is retried: the primary's name may take a moment to resolve.
    let args = standby.replica_args().join(" ");
    let connect = if standby.uses_slot() {
        format!(
            "-U {STANDBY_ROLE} -d 'dbname=postgres password={STANDBY_PASSWORD}' -C -S {STANDBY_ROLE}"
        )
    } else {
        "-U postgres".to_owned()
    };
    let script = format!(
        "set -e
         mkdir -p /var/lib/postgresql/replica
         chown postgres:postgres /var/lib/postgresql/replica
         until gosu postgres pg_basebackup -h {primary_name} {connect} \
               -D /var/lib/postgresql/replica/data -R -X stream -c fast; do
           rm -rf /var/lib/postgresql/replica/data
           sleep 0.5
         done
         exec gosu postgres postgres -D /var/lib/postgresql/replica/data {args}"
    );
    let replica = GenericImage::new("postgres", "18")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept read-only connections",
        ))
        .with_entrypoint("bash")
        .with_cmd(["-c", script.as_str()])
        .with_network(&network)
        .with_container_name(format!("pges-test-replica-{id}"))
        .with_startup_timeout(STARTUP_TIMEOUT)
        .start()
        .await
        .context("starting the replica container")?;

    let url =
        |host: &str, port: u16| format!("postgres://postgres:postgres@{host}:{port}/postgres");
    Ok(Pair {
        primary: url(
            &primary.get_host().await?.to_string(),
            primary.get_host_port_ipv4(5432).await?,
        ),
        replica: url(
            &replica.get_host().await?.to_string(),
            replica.get_host_port_ipv4(5432).await?,
        ),
        servers: Servers::Docker {
            primary: Box::new(primary),
            replica: Box::new(replica),
        },
    })
}

async fn start_local(standby: Standby) -> Result<Pair> {
    let dir = std::env::temp_dir().join(format!(
        "pges-replica-{}",
        &uuid::Uuid::now_v7().simple().to_string()[20..]
    ));
    let started = {
        let dir = dir.clone();
        tokio::task::spawn_blocking(move || start_local_clusters(&dir, standby)).await?
    };
    if let Err(error) = started {
        let _ = remove_local(&dir);
        return Err(error);
    }

    let url = |port: u16| {
        format!(
            "postgres://postgres@localhost/postgres?host={}&port={port}",
            dir.display()
        )
    };
    Ok(Pair {
        primary: url(LOCAL_PRIMARY_PORT),
        replica: url(LOCAL_REPLICA_PORT),
        servers: Servers::Local { dir },
    })
}

fn start_local_clusters(dir: &std::path::Path, standby: Standby) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    let primary = dir.join("primary");
    let replica = dir.join("replica");
    let socket_dir = dir.display().to_string();
    let options = |port: u16, args: &[&str]| {
        format!(
            "-k {socket_dir} -c listen_addresses= -p {port} {}",
            args.join(" ")
        )
    };
    let connect: Vec<String> = if standby.uses_slot() {
        [
            "-U",
            STANDBY_ROLE,
            "-d",
            "dbname=postgres",
            "-C",
            "-S",
            STANDBY_ROLE,
        ]
        .map(str::to_owned)
        .to_vec()
    } else {
        vec!["-U".to_owned(), "postgres".to_owned()]
    };

    run(Command::new("initdb").arg("-D").arg(&primary).args([
        "-U",
        "postgres",
        "--auth=trust",
        "--no-locale",
        "-E",
        "UTF8",
    ]))?;
    run(Command::new("pg_ctl")
        .arg("-D")
        .arg(&primary)
        .arg("-l")
        .arg(dir.join("primary.log"))
        .args([
            "-w",
            "start",
            "-o",
            &options(LOCAL_PRIMARY_PORT, &standby.primary_args()),
        ]))?;
    if standby.uses_slot() {
        run(Command::new("psql")
            .env("PGOPTIONS", "-c synchronous_commit=local")
            .args(["-h", &socket_dir, "-p", &LOCAL_PRIMARY_PORT.to_string()])
            .args([
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
            ])
            .arg(sql::statement::CREATE_STANDBY_ROLE.sql()))?;
    }
    run(Command::new("pg_basebackup")
        .args(["-h", &socket_dir, "-p", &LOCAL_PRIMARY_PORT.to_string()])
        .args(&connect)
        .arg("-D")
        .arg(&replica)
        .args(["-R", "-X", "stream", "-c", "fast"]))?;
    run(Command::new("pg_ctl")
        .arg("-D")
        .arg(&replica)
        .arg("-l")
        .arg(dir.join("replica.log"))
        .args([
            "-w",
            "start",
            "-o",
            &options(LOCAL_REPLICA_PORT, &standby.replica_args()),
        ]))
}

/// Stops both local clusters, if running, and deletes the directory.
fn remove_local(dir: &std::path::Path) -> Result<()> {
    for cluster in ["replica", "primary"] {
        let data = dir.join(cluster);
        if data.join("postmaster.pid").exists() {
            let _ = Command::new("pg_ctl")
                .arg("-D")
                .arg(&data)
                .args(["-m", "immediate", "-w", "stop"])
                .output();
        }
    }
    if dir.exists() {
        std::fs::remove_dir_all(dir).with_context(|| format!("deleting {}", dir.display()))?;
    }

    Ok(())
}

fn run(command: &mut Command) -> Result<()> {
    let program = command.get_program().to_string_lossy().into_owned();
    let output = command.output().with_context(|| {
        format!("running {program}; the local backend needs it on PATH (nix develop)")
    })?;
    if !output.status.success() {
        bail!(
            "{program} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    Ok(())
}

fn with_database(url: &str, database: &str) -> Result<String> {
    ensure!(
        !database.is_empty() && !database.contains(['/', '?']),
        "invalid database name {database:?}"
    );
    let mut parts = url_parts(url)?;
    parts.path = format!("/{database}");

    Ok(parts.join())
}
