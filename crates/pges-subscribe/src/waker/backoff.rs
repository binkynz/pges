//! The reconnect backoff of the wakers that hold a connection.

use std::time::Duration;

use tokio::time::Instant;

/// The first wait before trying to listen again after a failure.
const MIN_BACKOFF: Duration = Duration::from_millis(100);

/// The longest wait before trying to listen again; also how long a connection must stay up to reset it.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// When a waker may try to connect again.
#[derive(Debug, Default)]
pub(crate) struct Backoff {
    /// Failed attempts and short-lived connections since the last connection that stayed up.
    failures: u32,
    pub(crate) retry_at: Option<Instant>,
}

impl Backoff {
    pub(crate) fn failed(&mut self, now: Instant) {
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(now + self.delay());
    }

    pub(crate) fn connected(&mut self) {
        self.retry_at = None;
    }

    pub(crate) fn lost(&mut self, opened: Instant, now: Instant) {
        if now.saturating_duration_since(opened) >= MAX_BACKOFF {
            self.failures = 0;
            self.retry_at = None;
            return;
        }

        self.failed(now);
    }

    fn delay(&self) -> Duration {
        let doublings = self.failures.saturating_sub(1).min(16);

        MIN_BACKOFF.saturating_mul(1 << doublings).min(MAX_BACKOFF)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_backoff_doubles_up_to_its_cap_and_resets_after_a_lasting_connection() {
        let now = Instant::now();
        let mut backoff = Backoff::default();

        let mut delays = Vec::new();
        for _ in 0..8 {
            backoff.failed(now);
            delays.push(backoff.retry_at.unwrap() - now);
        }
        let ms = |n| Duration::from_millis(n);
        assert_eq!(
            delays,
            [
                ms(100),
                ms(200),
                ms(400),
                ms(800),
                ms(1600),
                ms(3200),
                ms(5000),
                ms(5000)
            ]
        );

        backoff.connected();
        assert_eq!(backoff.retry_at, None);
        // Lost soon after opening: still failing.
        backoff.lost(now, now + ms(10));
        assert_eq!(backoff.retry_at, Some(now + ms(10) + MAX_BACKOFF));
        // Lost after staying up: reconnect at once, and start over.
        backoff.connected();
        backoff.lost(now, now + MAX_BACKOFF);
        assert_eq!(backoff.retry_at, None);
        backoff.failed(now);
        assert_eq!(backoff.retry_at, Some(now + MIN_BACKOFF));
    }
}
