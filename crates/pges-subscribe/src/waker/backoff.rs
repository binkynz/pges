//! The reconnect backoff of the wakers that hold a connection.

use std::time::Duration;

use tokio::time::Instant;

/// The first wait after a failure: long enough not to spin on a refused connection, short enough that a
/// restart costs a subscriber little.
const MIN_BACKOFF: Duration = Duration::from_millis(100);

/// The longest wait, and how long a connection must stay up to reset the backoff. A sequencer handover or
/// a database restart usually ends within it, so a subscriber reconnects soon after.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// The most times the wait doubles, so the multiplier cannot overflow; `MIN_BACKOFF` doubled this often is
/// far past `MAX_BACKOFF`.
const MAX_DOUBLINGS: u32 = 16;

/// When a waker may try to connect again: after a failure it waits [`MIN_BACKOFF`], doubling with each
/// further failure up to [`MAX_BACKOFF`]. The wait is stored as a deadline, so a waker call that is dropped
/// and made again waits only for what is left of it.
#[derive(Debug, Default)]
pub(crate) struct Backoff {
    /// Failed attempts and short-lived connections since the last connection that stayed up.
    failures: u32,
    retry_at: Option<Instant>,
}

impl Backoff {
    /// When the next attempt may start; `None` for at once.
    pub(crate) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    /// An attempt failed at `now`.
    pub(crate) fn failed(&mut self, now: Instant) {
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(now + self.delay());
    }

    /// An attempt succeeded: the next one, after the connection is lost, may start at once.
    pub(crate) fn connected(&mut self) {
        self.retry_at = None;
    }

    /// A connection opened at `opened` was lost at `now`: a failure unless it stayed up for
    /// [`MAX_BACKOFF`].
    pub(crate) fn lost(&mut self, opened: Instant, now: Instant) {
        if now.saturating_duration_since(opened) >= MAX_BACKOFF {
            self.failures = 0;
            self.retry_at = None;
            return;
        }

        self.failed(now);
    }

    fn delay(&self) -> Duration {
        let doublings = self.failures.saturating_sub(1).min(MAX_DOUBLINGS);

        MIN_BACKOFF.saturating_mul(1 << doublings).min(MAX_BACKOFF)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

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

    proptest! {
        /// However failures and lost connections interleave, each wait is between the bounds, never
        /// shorter than the one before while failures continue, and a connection that stayed up starts over.
        #[test]
        fn waits_grow_within_the_bounds(
            uptimes in prop::collection::vec(prop::option::of(0_u64..10_000), 1..40)
        ) {
            let now = Instant::now();
            let mut backoff = Backoff::default();
            let mut previous = Duration::ZERO;

            for uptime in uptimes {
                match uptime {
                    None => backoff.failed(now),
                    Some(millis) => {
                        backoff.connected();
                        prop_assert_eq!(backoff.retry_at(), None);
                        backoff.lost(now, now + Duration::from_millis(millis));
                    }
                }

                match backoff.retry_at() {
                    None => {
                        let stayed_up = uptime.map(Duration::from_millis);
                        prop_assert!(stayed_up.is_some_and(|up| up >= MAX_BACKOFF));
                        previous = Duration::ZERO;
                    }
                    Some(retry_at) => {
                        let lost_at = now + Duration::from_millis(uptime.unwrap_or(0));
                        let wait = retry_at - lost_at;
                        prop_assert!((MIN_BACKOFF..=MAX_BACKOFF).contains(&wait), "{:?}", wait);
                        prop_assert!(wait >= previous, "{:?} after {:?}", wait, previous);
                        previous = wait;
                    }
                }
            }
        }
    }
}
