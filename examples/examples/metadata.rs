//! Metadata: a request sets its correlation id and actor once, with an ambient scope, and the current span's
//! trace is recorded with the `otel` feature. A worker that handles the event gives the commit it causes the
//! event's follow-up metadata: the same correlation and trace, and the event's commit as the cause.
//!
//! Run it with `cargo run -p pges-examples --example metadata`.

use std::future::IntoFuture as _;

use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::{Instrument as _, instrument::WithSubscriber as _};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::layer::SubscriberExt as _;

use pges::core::{metadata, stream, version};
use pges::postgres::{ambient, store};
use pges_examples::{harness, shop};

#[tokio::main]
async fn main() -> Result<()> {
    run().await
}

/// Runs the example on a scratch database. Spans get OpenTelemetry contexts from a tracer that exports
/// nothing; here they are only read back.
pub async fn run() -> Result<()> {
    let provider = SdkTracerProvider::builder().build();
    let tracing = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("example")));
    harness::run(metadata).with_subscriber(tracing).await
}

async fn metadata(env: &harness::Env) -> Result<()> {
    let store = &env.store;

    // Where the request enters: one scope for everything it appends.
    let mut request = metadata::Metadata::default();
    request.correlation_id = Some(metadata::CorrelationId::new_v7());
    request.actor = Some("customer:ann".into());
    let order = stream::StreamId::new_v7();
    let placed = [shop::OrderEvent::placed(stream::StreamId::new_v7(), "brake-pad", 1)];
    let span = tracing::info_span!("place_order");
    ambient::scope(
        request.clone(),
        store.append(order, version::ExpectedVersion::NoStream, &placed),
    )
    .instrument(span.clone())
    .await?;
    let trace_id = span.context().span().span_context().trace_id().to_string();

    // Later a worker ships it. The follow-up carries the request's trace, which wins over the worker's span.
    let placed = read(store, order).await?.pop().context("no order")?;
    let mut follow_up = placed.follow_up();
    follow_up.actor = Some("warehouse".into());
    store
        .append(
            order,
            version::ExpectedVersion::Exact(placed.version),
            &[shop::OrderEvent::Shipped],
        )
        .metadata(follow_up)
        .into_future()
        .instrument(tracing::info_span!("ship"))
        .await?;
    let shipped = read(store, order).await?.pop().context("no shipment")?;

    for event in [&placed, &shipped] {
        println!("{:?}: {:?}", event.event, event.metadata);
    }
    let traced = |event: &stream::StreamEvent<shop::OrderEvent>| {
        event.metadata.trace.as_ref().is_some_and(|trace| trace.traceparent.contains(&trace_id))
    };
    ensure!(placed.metadata.correlation_id == request.correlation_id);
    ensure!(placed.metadata.actor == request.actor);
    ensure!(traced(&placed), "the order did not record the request's trace");
    ensure!(shipped.metadata.correlation_id == request.correlation_id);
    ensure!(shipped.metadata.causation_id == Some(placed.commit_id.into()));
    ensure!(shipped.metadata.actor.as_deref() == Some("warehouse"));
    ensure!(traced(&shipped), "the shipment did not keep the request's trace");
    Ok(())
}

async fn read(
    store: &store::Store,
    id: stream::StreamId,
) -> Result<Vec<stream::StreamEvent<shop::OrderEvent>>> {
    Ok(store.read_stream(id, version::Version::FIRST).try_collect().await?)
}
