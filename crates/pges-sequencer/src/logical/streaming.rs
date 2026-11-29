//! The open replication stream, and the status updates that keep the server from ending it.

use std::time::Duration;

use tokio::time::Instant;

use pges_core::lsn;
use pges_replication::stream;

use crate::{logical, source};

/// How long closing waits for the server to end streaming before it leaves the server to notice the closed
/// socket.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The stream while the source is open, and when the last status update went out.
#[derive(Debug)]
pub(super) struct Streaming {
    stream: Option<stream::ReplicationStream>,
    status_sent: Instant,
}

impl Streaming {
    pub(super) fn new() -> Self {
        Self {
            stream: None,
            status_sent: Instant::now(),
        }
    }

    /// Streams from `stream`; `START_REPLICATION` counts as a status update.
    pub(super) fn started(&mut self, stream: stream::ReplicationStream) {
        self.stream = Some(stream);
        self.status_sent = Instant::now();
    }

    /// Drops the stream without ending it.
    pub(super) fn forget(&mut self) {
        self.stream = None;
    }

    pub(super) fn take(&mut self) -> Option<stream::ReplicationStream> {
        self.stream.take()
    }

    /// The next message, or `None` if none arrived within `wait`. Cancel safe. Fails with a transient error
    /// when the source is not open, the stream fails, or the server ends it.
    pub(super) async fn receive(
        &mut self,
        wait: Duration,
    ) -> Result<Option<stream::ReplicationMessage>, source::SourceError> {
        let stream = self.stream()?;
        match tokio::time::timeout(wait, stream.next()).await {
            Ok(message) => message
                .map_err(logical::transient)?
                .ok_or_else(|| logical::transient_message("the server ended streaming"))
                .map(Some),
            Err(_) => Ok(None),
        }
    }

    /// Sends a status update if none went out for `interval`, so the server does not time the connection out
    /// while the sequencer is busy.
    pub(super) async fn heartbeat(
        &mut self,
        interval: Duration,
    ) -> Result<(), source::SourceError> {
        if self.status_sent.elapsed() < interval {
            return Ok(());
        }

        self.stream()?
            .send_status(stream::Reply::NotRequested)
            .await
            .map_err(logical::transient)?;
        self.status_sent = Instant::now();
        Ok(())
    }

    /// Confirms `lsn` to the slot, if the stream is open.
    pub(super) async fn confirm(&mut self, lsn: lsn::Lsn) -> Result<(), source::SourceError> {
        if let Some(stream) = &mut self.stream {
            stream.confirm(lsn).await.map_err(logical::transient)?;
            self.status_sent = Instant::now();
        }

        Ok(())
    }

    /// Sends a status update every `interval` while the stream is open; resolves only on an error.
    pub(super) async fn keep_alive(
        &mut self,
        interval: Duration,
    ) -> Result<(), source::SourceError> {
        if self.stream.is_none() {
            return Ok(());
        }

        loop {
            tokio::time::sleep_until(self.status_sent + interval).await;
            self.heartbeat(interval).await?;
        }
    }

    fn stream(&mut self) -> Result<&mut stream::ReplicationStream, source::SourceError> {
        self.stream
            .as_mut()
            .ok_or_else(|| logical::transient_message("the logical source is not open"))
    }
}

/// Ends streaming (`CopyDone`) and closes the replication connection, so the walsender lets go of the slot
/// at once instead of after `wal_sender_timeout`. Gives up after [`CLOSE_TIMEOUT`].
pub(super) async fn stop(stream: stream::ReplicationStream) {
    let stopped = tokio::time::timeout(CLOSE_TIMEOUT, async {
        let connection = stream.stop().await.map_err(logical::transient)?;
        connection.close().await.map_err(logical::transient)
    })
    .await;
    match stopped {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(%error, "closing the replication stream failed"),
        Err(_) => tracing::debug!("closing the replication stream timed out"),
    }
}
