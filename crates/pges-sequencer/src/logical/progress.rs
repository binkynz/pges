//! The source's positions in the WAL and the token that carries them. Plain state: the caller reads the
//! stream and confirms the slot.

use std::time::Duration;

use tokio::time::Instant;

use pges_core::lsn;

use crate::source;

/// The first byte of every token this release writes: its format. Format 1 is the byte, then one LSN,
/// big-endian. Tokens are stored, and a standby of the previous release may read one after a leader handoff,
/// so a format never changes: a new one gets a new byte, and the release that writes it first raises the
/// shared scope's `min_compatible`, so older releases refuse to lead instead of reading it.
const TOKEN_FORMAT: u8 = 1;
/// The length of a format-1 token.
const TOKEN_LEN: usize = 1 + size_of::<u64>();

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
        // The sequencer stores only tokens of batches this stream handed out.
        debug_assert!(
            self.acked <= self.delivered,
            "acknowledged {:?} past the newest token handed out, {:?}",
            self.acked,
            self.delivered
        );

        Ok(Some(self.acked))
    }
}

pub(super) fn encode_token(lsn: lsn::Lsn) -> Vec<u8> {
    if lsn == lsn::Lsn::ZERO {
        return Vec::new();
    }

    let mut token = Vec::with_capacity(TOKEN_LEN);
    token.push(TOKEN_FORMAT);
    token.extend_from_slice(&lsn.get().to_be_bytes());
    token
}

/// An empty token means none: nothing was delivered before it was stored.
pub(super) fn decode_token(token: &[u8]) -> Result<Option<lsn::Lsn>, source::SourceError> {
    let [format, lsn @ ..] = token else {
        return Ok(None);
    };
    if *format != TOKEN_FORMAT {
        return Err(source::SourceError::Invalid(format!(
            "logical token format {format} is unknown to this release, which reads format {TOKEN_FORMAT}"
        )));
    }

    let bytes: [u8; TOKEN_LEN - 1] = lsn.try_into().map_err(|_| {
        source::SourceError::Invalid(format!(
            "a format-{TOKEN_FORMAT} logical token has {TOKEN_LEN} bytes, not {}",
            token.len()
        ))
    })?;
    Ok(Some(lsn::Lsn::new(u64::from_be_bytes(bytes))))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(10);

    fn at(n: u64) -> lsn::Lsn {
        lsn::Lsn::new(n)
    }

    #[test]
    fn a_stream_resumes_after_its_token() {
        let progress = Progress::new(Some(at(0x200)), Instant::now());

        assert!(progress.covers(at(0x200)));
        assert!(!progress.covers(at(0x201)));
        assert_eq!(progress.delivered(), at(0x200));
        assert_eq!(progress.acked(), at(0x200));
        assert_eq!(progress.token(), encode_token(at(0x200)));
        assert_eq!(
            Progress::new(None, Instant::now()).token(),
            Vec::<u8>::new()
        );
    }

    #[test]
    fn the_idle_position_is_due_once_per_interval() {
        let start = Instant::now();
        let mut progress = Progress::new(Some(at(0x100)), start);
        assert!(!progress.idle_due(INTERVAL, start + INTERVAL));
        assert_eq!(progress.idle_wait(INTERVAL, start + INTERVAL), INTERVAL);

        progress.note_idle(at(0x180), Backlog::Empty);
        assert!(!progress.idle_due(INTERVAL, start + Duration::from_secs(4)));
        assert_eq!(
            progress.idle_wait(INTERVAL, start + Duration::from_secs(4)),
            Duration::from_secs(6)
        );
        assert!(progress.idle_due(INTERVAL, start + INTERVAL));
        assert_eq!(
            progress.idle_wait(INTERVAL, start + INTERVAL),
            Duration::ZERO
        );

        progress.begin_batch(start + INTERVAL);
        assert_eq!(progress.token(), encode_token(at(0x180)));
        assert!(!progress.idle_due(INTERVAL, start + INTERVAL * 3));
    }

    #[test]
    fn an_idle_position_with_a_backlog_is_ignored() {
        let mut progress = Progress::new(Some(at(0x100)), Instant::now());
        progress.note_idle(at(0x180), Backlog::Pending);
        progress.begin_batch(Instant::now());

        assert_eq!(progress.delivered(), at(0x100));
    }

    #[test]
    fn a_batch_moves_the_token_to_its_newest_transaction() {
        let mut progress = Progress::new(Some(at(0x100)), Instant::now());

        progress.deliver(at(0x200));
        assert_eq!(progress.delivered(), at(0x200));
        assert_eq!(progress.token(), encode_token(at(0x200)));

        progress.deliver(at(0x150));
        assert_eq!(progress.delivered(), at(0x200));
    }

    #[test]
    fn an_empty_or_invalid_ack_confirms_nothing() {
        let mut progress = Progress::new(Some(at(0x100)), Instant::now());

        assert_eq!(progress.ack(&[]).unwrap(), None);
        assert!(matches!(
            progress.ack(&[1, 2, 3]),
            Err(source::SourceError::Invalid(_))
        ));
        assert_eq!(progress.acked(), at(0x100));
    }

    #[derive(Debug, Clone)]
    enum Step {
        /// A keepalive or an empty transaction at this distance past the newest position seen.
        Idle { ahead: u64, backlog: Backlog },
        /// A batch handing out transactions up to this distance past the newest position seen, if any.
        Batch { ahead: Option<u64> },
        /// The sequencer stores the token of the batch this many batches back.
        Ack { back: usize },
        /// Time passes.
        Wait { secs: u64 },
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (
                1u64..100,
                prop_oneof![Just(Backlog::Empty), Just(Backlog::Pending)]
            )
                .prop_map(|(ahead, backlog)| Step::Idle { ahead, backlog }),
            prop::option::of(1u64..100).prop_map(|ahead| Step::Batch { ahead }),
            (0usize..4).prop_map(|back| Step::Ack { back }),
            (0u64..20).prop_map(|secs| Step::Wait { secs }),
        ]
    }

    proptest! {
        /// Tokens round-trip; zero is the empty token.
        #[test]
        fn tokens_round_trip(n in any::<u64>()) {
            let token = encode_token(at(n));
            prop_assert_eq!(decode_token(&token).unwrap(), (n != 0).then(|| at(n)));
            prop_assert_eq!(token.len(), if n == 0 { 0 } else { TOKEN_LEN });
        }

        /// Batch tokens never go back; the slot is confirmed only to a token the sequencer stored, never
        /// past the newest one, and never backwards; an idle position moves the token only when it was
        /// seen with nothing pending.
        #[test]
        fn positions_only_move_forward(
            resume in prop::option::of(1u64..1_000),
            steps in prop::collection::vec(step(), 0..60),
        ) {
            let start = Instant::now();
            let mut now = start;
            let mut progress = Progress::new(resume.map(at), start);
            let mut seen = resume.unwrap_or(0);
            let mut quiet_idle = resume.unwrap_or(0);
            let mut tokens = vec![progress.token()];
            let mut stored: Option<lsn::Lsn> = None;
            let mut confirmed: Option<lsn::Lsn> = None;

            for step in steps {
                match step {
                    Step::Idle { ahead, backlog } => {
                        seen += ahead;
                        progress.note_idle(at(seen), backlog);
                        if backlog == Backlog::Empty {
                            quiet_idle = seen;
                        }
                    }
                    Step::Batch { ahead } => {
                        let before = progress.delivered();
                        progress.begin_batch(now);
                        prop_assert!(progress.delivered().get() <= before.get().max(quiet_idle));
                        if let Some(ahead) = ahead {
                            seen += ahead;
                            progress.deliver(at(seen));
                        }
                        prop_assert!(progress.delivered() >= before);
                        tokens.push(progress.token());
                    }
                    Step::Ack { back } => {
                        let token = &tokens[tokens.len().saturating_sub(back + 1)];
                        let decoded = decode_token(token).unwrap();
                        stored = stored.max(decoded);
                        let confirm = progress.ack(token).unwrap();
                        prop_assert_eq!(confirm.is_some(), decoded.is_some());
                        if let Some(confirm) = confirm {
                            prop_assert_eq!(Some(confirm), stored.max(resume.map(at)));
                            prop_assert!(confirmed.is_none_or(|before| confirm >= before));
                            prop_assert!(confirm <= progress.delivered());
                            confirmed = Some(confirm);
                        }
                    }
                    Step::Wait { secs } => now += Duration::from_secs(secs),
                }
                prop_assert!(progress.acked() <= progress.delivered());
            }
        }
    }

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

    #[test]
    fn a_token_starts_with_its_format() {
        let token = encode_token(lsn::Lsn::new(0x0102_0304_0506_0708));

        assert_eq!(token, [1, 1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn a_token_of_an_unknown_format_is_refused() {
        let unknown = [2, 0, 0, 0, 0, 0, 0, 0, 1];
        let unformatted = 0x16_B374_D848_u64.to_be_bytes();

        assert!(matches!(
            decode_token(&unknown),
            Err(source::SourceError::Invalid(reason)) if reason.contains("format 2 is unknown")
        ));
        assert!(matches!(
            decode_token(&unformatted),
            Err(source::SourceError::Invalid(_))
        ));
    }
}
