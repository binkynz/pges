//! The sequencer, set up by hand as the `pges-sequencer` binary runs it in a process of its own:
//! `pges-sequencer bootstrap` once for the logical source, then `pges-sequencer --grpc-listen 0.0.0.0:50051`
//! on one or more hosts; one leads, the others stand by.
//!
//! It runs twice. The logical source, the default, reads a replication slot. The outbox source reads a queue
//! that a store created with the outbox option fills, for servers without logical replication. Either way
//! the sequencer serves its gRPC watch, and a subscription elsewhere wakes through a `GrpcWaker` given every
//! sequencer's address.
//!
//! Run it with `cargo run -p pges-examples --example sequencer`.

use anyhow::Result;
use tokio::sync::oneshot;

use pges::core::{stream, version};
use pges::postgres::store;
use pges::replication::config;
use pges::sequencer::{grpc, logical, outbox, sequencer};
use pges::subscribe::{batch, handler, subscription::StoreExt, waker};
use pges_examples::{database, shop, wait};

#[derive(Debug, Clone, Copy)]
enum Source {
    Logical,
    Outbox,
}

/// Prints each order: at least once, outside any transaction.
struct Printer;

impl handler::Handler for Printer {
    async fn handle(&mut self, batch: &batch::Batch) -> Result<(), handler::HandlerError> {
        for event in batch.decode::<shop::OrderEvent>() {
            let event = event?;
            println!("  {:?} on stream {}", event.event, event.stream_id);
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database, once for each source.
pub async fn run() -> Result<()> {
    for source in [Source::Logical, Source::Outbox] {
        println!("{source:?} source:");
        database::scratch(async |db| sequence(db, source).await).await?;
    }
    Ok(())
}

async fn sequence(db: &database::Database, source: Source) -> Result<()> {
    let mut definition = store::StoreDefinition::default();
    if let Source::Outbox = source {
        definition.outbox = store::Outbox::Enabled;
    }
    let pool = db.pool().await?;
    let store = shop::open(pool.clone(), definition).await?;

    // The sequencer's process: a pool of its own, a source, and the gRPC watch on a local port.
    let sequencer_pool = db.pool().await?;
    let config = sequencer::SequencerConfig::default();
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let (watch, sequencing) = match source {
        Source::Logical => {
            let replication = config::Config::from_url(db.url())?;
            let mut source = logical::LogicalSource::new(
                sequencer_pool.clone(),
                replication,
                logical::LogicalConfig::default(),
            );
            // The slot must exist before the first append, or it would never deliver that append.
            source.bootstrap().await?;
            let sequencer = sequencer::Sequencer::new(sequencer_pool.clone(), source, config);
            (sequencer.watch(), tokio::spawn(sequencer.run(stopped)))
        }
        Source::Outbox => {
            let source =
                outbox::OutboxSource::new(sequencer_pool.clone(), outbox::OutboxConfig::default());
            let sequencer = sequencer::Sequencer::new(sequencer_pool.clone(), source, config);
            (sequencer.watch(), tokio::spawn(sequencer.run(stopped)))
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let (stop_server, server_stopped) = oneshot::channel::<()>();
    let serving = tokio::spawn(grpc::WatchService::new(watch.clone()).serve(listener, async {
        let _ = server_stopped.await;
    }));
    let fence = wait::leading(&watch).await?;
    println!("  leading with fence {}, watch at {endpoint}", fence.get());

    // The application's process: it knows the store and the sequencers' addresses, nothing else.
    let waker =
        waker::grpc::GrpcWaker::new(store.store_id(), pges::core::non_empty![endpoint.parse()?]);
    let printer = store
        .subscription(pges::subscribe::subscription_name!("order-printer.v1"))
        .category::<shop::OrderEvent>()
        .waker(waker)
        .run(Printer)
        .spawn();
    let customer = stream::StreamId::new_v7();
    for quantity in 1..=3 {
        let placed = [shop::OrderEvent::placed(customer, "brake-pad", quantity)];
        store
            .append(stream::StreamId::new_v7(), version::ExpectedVersion::NoStream, &placed)
            .await?;
    }
    wait::handled(&printer, wait::position(3)?).await?;

    // Stop the sequencer before its server, so open watches end with the sequencer's last values.
    printer.shutdown().await?;
    let _ = stop.send(());
    sequencing.await??;
    let _ = stop_server.send(());
    serving.await??;
    sequencer_pool.close().await;
    pool.close().await;
    Ok(())
}
