//! The source's positions in the WAL and the token that carries them. Plain state: the caller reads the
//! stream and confirms the slot.

use std::time::Duration;

use tokio::time::Instant;

use pges_core::lsn;

use crate::source;

/// A token is one LSN, big-endian; the stored format, so it never changes.
const TOKEN_LEN: usize = 8;

/// Where one stream stands: where it resumed, what was handed out and acknowledged, and how far the WAL
/// carried nothing to sequence.
#[derive(Debug)]
pub(super) struct Progress {
    /// A transaction that ends at or below it was sequenced before the stream started.
    resume: lsn::Lsn,
    /// The position of the newest batch handed out: its token.
    delivered: lsn::Lsn,
    /// The newest token the sequencer stored; the slot is never confirmed past it.
    acked: lsn::Lsn,
    /// The newest WAL position up to which the stream carried nothing to sequence, seen while nothing was
    /// buffered: the token of the next empty batch.
    idle: lsn::Lsn,
    /// When `delivered` last moved up to `idle`.
    idle_reported: Instant,
}

/// Whether something received from the stream is not handed out yet: a buffered transaction, or one
/// that began and has not committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Backlog {
    Empty,
    Pending,
}

impl Progress {
    /// The positions of a stream that resumes after `token` (`None`: from the slot's start).
    pub(super) fn new(token: Option<lsn::Lsn>, now: Instant) -> Self {
        let at = token.unwrap_or(lsn::Lsn::ZERO);

        Self {
            resume: at,
            delivered: at,
            acked: at,
            idle: at,
            idle_reported: now,
        }
    }

    pub(super) fn delivered(&self) -> lsn::Lsn {
        self.delivered
    }

    pub(super) fn acked(&self) -> lsn::Lsn {
        self.acked
    }

    /// Whether a transaction that ends at `end` was sequenced before this stream started.
    pub(super) fn covers(&self, end: lsn::Lsn) -> bool {
        end <= self.resume
    }

    /// Records `lsn` as the idle position if everything received before it is handed out.
    pub(super) fn note_idle(&mut self, lsn: lsn::Lsn, backlog: Backlog) {
        if backlog == Backlog::Empty && lsn > self.delivered.max(self.idle) {
            self.idle = lsn;
        }
    }

    /// Whether the idle position goes out as an empty batch: it moved past the last token, and the last
    /// one went out at least `interval` ago. Each empty batch writes WAL of its own, which the next
    /// keepalive reports, so they are spaced out.
    pub(super) fn idle_due(&self, interval: Duration, now: Instant) -> bool {
        self.idle > self.delivered && now.saturating_duration_since(self.idle_reported) >= interval
    }

    /// How long to wait for a message while nothing is buffered: `interval`, until the next status
    /// update, or less, until the idle position is due.
    pub(super) fn idle_wait(&self, interval: Duration, now: Instant) -> Duration {
        if self.idle <= self.delivered {
            return interval;
        }

        interval.saturating_sub(now.saturating_duration_since(self.idle_reported))
    }

    /// Starts a batch at the idle position, if it is newer than the last token. It was recorded only while
    /// nothing was buffered, so every buffered transaction ends after it.
    pub(super) fn begin_batch(&mut self, now: Instant) {
        if self.idle > self.delivered {
            self.delivered = self.idle;
            self.idle_reported = now;
        }
    }

    /// Records that the batch handed out transactions up to `end`.
    pub(super) fn deliver(&mut self, end: lsn::Lsn) {
        self.delivered = self.delivered.max(end);
    }

    /// The token of the batch handed out last.
    pub(super) fn token(&self) -> Vec<u8> {
        encode_token(self.delivered)
    }

    /// Records that the sequencer stored `token`, and returns the position the slot may be confirmed to:
    /// the newest token acknowledged. `None` for an empty token, which confirms nothing. Fails with
    /// [`source::SourceError::Invalid`] for a token that is not a logical token.
    pub(super) fn ack(&mut self, token: &[u8]) -> Result<Option<lsn::Lsn>, source::SourceError> {
        let Some(acked) = decode_token(token)? else {
            return Ok(None);
        };
        self.acked = self.acked.max(acked);

        Ok(Some(self.acked))
    }
}

pub(super) fn encode_token(lsn: lsn::Lsn) -> Vec<u8> {
    if lsn == lsn::Lsn::ZERO {
        return Vec::new();
    }

    lsn.get().to_be_bytes().to_vec()
}

/// An empty token means none: nothing was delivered before it was stored.
pub(super) fn decode_token(token: &[u8]) -> Result<Option<lsn::Lsn>, source::SourceError> {
    if token.is_empty() {
        return Ok(None);
    }

    let bytes: [u8; TOKEN_LEN] = token.try_into().map_err(|_| {
        source::SourceError::Invalid(format!(
            "a logical token has {TOKEN_LEN} bytes, not {}",
            token.len()
        ))
    })?;
    Ok(Some(lsn::Lsn::new(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_round_trip_and_empty_means_none() {
        let lsn = lsn::Lsn::new(0x16_B374_D848);
        assert_eq!(decode_token(&encode_token(lsn)).unwrap(), Some(lsn));
        assert_eq!(encode_token(lsn).len(), TOKEN_LEN);
        assert_eq!(encode_token(lsn::Lsn::ZERO), Vec::<u8>::new());
        assert_eq!(decode_token(&[]).unwrap(), None);
        assert!(matches!(
            decode_token(&[1, 2, 3]),
            Err(source::SourceError::Invalid(_))
        ));
    }
}
