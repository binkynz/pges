//! A ready store for one run of an example: the shop's store on a scratch database, with the sequencer and
//! its logical source running in the same process.

use anyhow::Result;
use sqlx::PgPool;
use tokio::{sync::oneshot, task::JoinHandle};

use pges::core::high_water;
use pges::postgres::store;
use pges::replication::config;
use pges::sequencer::{logical, sequencer, watch};
use pges::subscribe::waker;

use crate::{database, shop, wait};

/// The shop's store, with a sequencer logging its commits. From [`run`].
pub struct Env {
    /// The shop's store, its categories and event types registered.
    pub store: store::Store,
    /// The application's pool, which the store uses.
    pub pool: PgPool,
    watch: watch::Watch,
    sequencer: Sequencer,
}

impl Env {
    /// A waker for subscriptions of the store, woken by the in-process sequencer.
    pub fn waker(&self) -> waker::inproc::InprocWaker {
        waker::inproc::InprocWaker::new(self.high_water())
    }

    /// The store's high-water mark, as the sequencer moves it.
    pub fn high_water(&self) -> tokio::sync::watch::Receiver<high_water::HighWater> {
        self.watch.high_water(self.store.store_id())
    }

    async fn start(db: &database::Database) -> Result<Self> {
        let pool = db.pool().await?;
        let store = shop::open(pool.clone(), store::StoreDefinition::default()).await?;

        // The slot must exist before the first append, or it would never deliver that append.
        let sequencer_pool = db.pool().await?;
        let mut source = logical::LogicalSource::new(
            sequencer_pool.clone(),
            config::Config::from_url(db.url())?,
            logical::LogicalConfig::default(),
        );
        source.bootstrap().await?;
        let sequencer = sequencer::Sequencer::new(
            sequencer_pool.clone(),
            source,
            sequencer::SequencerConfig::default(),
        );
        let watch = sequencer.watch();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(sequencer.run(async {
            let _ = stopped.await;
        }));
        wait::leading(&watch).await?;

        Ok(Self { store, pool, watch, sequencer: Sequencer { pool: sequencer_pool, stop, task } })
    }

    async fn stop(self) -> Result<()> {
        let _ = self.sequencer.stop.send(());
        let stopped = self.sequencer.task.await;

        self.sequencer.pool.close().await;
        self.pool.close().await;
        Ok(stopped??)
    }
}

/// Runs `example` on a new [`Env`]. Then it stops the sequencer and drops the database, whether or not
/// `example` fails.
pub async fn run(example: impl AsyncFnOnce(&Env) -> Result<()>) -> Result<()> {
    database::scratch(async |db| {
        let env = Env::start(db).await?;
        let result = example(&env).await;
        let stopped = env.stop().await;

        result.and(stopped)
    })
    .await
}

/// The running sequencer: its pool, its shutdown signal and its task.
struct Sequencer {
    pool: PgPool,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), std::sync::Arc<sequencer::RunError>>>,
}
