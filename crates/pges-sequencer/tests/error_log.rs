//! The sequencer logs an error as `&dyn std::error::Error`, so a subscriber sees its whole source chain. A
//! `DbError`'s own message has only the SQLSTATE; the server's message is its source.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    error::Error,
    fmt,
    sync::{Arc, Mutex},
};

use anyhow::Result;
use sqlx::Executor as _;
use tracing_subscriber::layer::SubscriberExt as _;

use pges_postgres::error;

#[tokio::test]
async fn a_logged_database_error_carries_the_server_message() -> Result<()> {
    let db = pges_testing::TestDb::new().await?;
    let mut conn = db.connect().await?;
    let failed = conn.execute("SELECT 1 / 0").await.unwrap_err();
    drop(conn);
    db.cleanup().await?;
    let error = error::DbError::from(failed);
    assert!(!error.to_string().contains("division by zero"));

    let capture = Capture::default();
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    tracing::subscriber::with_default(subscriber, || {
        tracing::warn!(error = &error as &dyn Error, "the statement failed");
    });

    let logged = capture.0.lock().unwrap().clone();
    assert!(logged.contains("SQLSTATE 22012"), "{logged}");
    assert!(logged.contains("division by zero"), "{logged}");
    Ok(())
}

/// Records each event's error fields as their messages, source after source.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<String>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut logged = self.0.lock().unwrap();
        event.record(&mut Chain(&mut logged));
    }
}

struct Chain<'a>(&'a mut String);

impl tracing::field::Visit for Chain<'_> {
    fn record_error(&mut self, _: &tracing::field::Field, value: &(dyn Error + 'static)) {
        let mut next = Some(value);
        while let Some(error) = next {
            self.0.push_str(&error.to_string());
            self.0.push_str(": ");
            next = error.source();
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn fmt::Debug) {}
}
