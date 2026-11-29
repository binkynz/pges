//! Waiting for the commit of a log row that is missing for no known reason: it may not be visible yet, as
//! its writer can still wait for a synchronous standby when a source sequences it.

use std::time::Duration;

use tokio::time::Instant;

use pges_core::position;

/// The first pause before reading a page again: short, so a commit that becomes visible at once costs
/// little delay.
const PAUSE_MIN: Duration = Duration::from_millis(1);

/// The longest pause before reading a page again: the doubling stops here, so a commit that becomes visible
/// late is read within this of it.
const PAUSE_MAX: Duration = Duration::from_millis(50);

/// The wait for the commit of one log row, if a read is waiting for one.
#[derive(Debug, Clone)]
pub(super) struct Invisible {
    /// How long a log row's commit may stay missing for no known reason before the read fails with
    /// `Corrupt`.
    timeout: Duration,
    waiting: Option<Waiting>,
}

/// What to do after a read found the commit of a log row missing for no known reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Pause {
    /// The wait for this row began: read again after this pause.
    Began(Duration),
    /// The wait for this row goes on: read again after this pause, twice the last one up to [`PAUSE_MAX`].
    Continued(Duration),
    /// The row's commit has been missing for the timeout: stop waiting.
    TimedOut,
}

#[derive(Debug, Clone, Copy)]
struct Waiting {
    position: position::Position,
    since: Instant,
    pause: Duration,
}

impl Invisible {
    pub(super) fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            waiting: None,
        }
    }

    /// A read found every commit it needed: any wait is over.
    pub(super) fn visible(&mut self) {
        self.waiting = None;
    }

    /// The pause after a read at `now` found the commit of the log row at `position` missing for no known
    /// reason. A row other than the one waited for begins a new wait.
    pub(super) fn missing(&mut self, position: position::Position, now: Instant) -> Pause {
        let waiting = match &mut self.waiting {
            Some(waiting) if waiting.position == position => waiting,
            _ => {
                self.waiting = Some(Waiting {
                    position,
                    since: now,
                    pause: PAUSE_MIN,
                });
                return Pause::Began(PAUSE_MIN);
            }
        };
        if now.saturating_duration_since(waiting.since) >= self.timeout {
            self.waiting = None;
            return Pause::TimedOut;
        }

        waiting.pause = (waiting.pause * 2).min(PAUSE_MAX);
        Pause::Continued(waiting.pause)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(10);

    fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    #[test]
    fn pauses_double_up_to_the_longest() {
        let now = Instant::now();
        let mut invisible = Invisible::new(TIMEOUT);

        assert_eq!(invisible.missing(at(5), now), Pause::Began(PAUSE_MIN));
        let pauses: Vec<Pause> = (0..7).map(|_| invisible.missing(at(5), now)).collect();

        assert_eq!(
            pauses,
            [2, 4, 8, 16, 32, 50, 50]
                .map(|ms| Pause::Continued(Duration::from_millis(ms)))
                .to_vec()
        );
    }

    #[test]
    fn another_row_begins_a_new_wait() {
        let now = Instant::now();
        let mut invisible = Invisible::new(TIMEOUT);
        invisible.missing(at(5), now);
        invisible.missing(at(5), now);

        assert_eq!(
            invisible.missing(at(6), now + TIMEOUT),
            Pause::Began(PAUSE_MIN)
        );
    }

    #[test]
    fn a_visible_page_ends_the_wait() {
        let now = Instant::now();
        let mut invisible = Invisible::new(TIMEOUT);
        invisible.missing(at(5), now);

        invisible.visible();

        assert_eq!(
            invisible.missing(at(5), now + TIMEOUT),
            Pause::Began(PAUSE_MIN)
        );
    }

    #[test]
    fn a_commit_missing_for_the_timeout_stops_the_wait() {
        let now = Instant::now();
        let mut invisible = Invisible::new(TIMEOUT);
        invisible.missing(at(5), now);

        assert!(matches!(
            invisible.missing(at(5), now + TIMEOUT - Duration::from_millis(1)),
            Pause::Continued(_)
        ));
        assert_eq!(invisible.missing(at(5), now + TIMEOUT), Pause::TimedOut);
        assert_eq!(
            invisible.missing(at(5), now + TIMEOUT),
            Pause::Began(PAUSE_MIN)
        );
    }

    proptest! {
        /// Every pause is between the first and the longest, and a wait times out only once it has lasted
        /// the timeout.
        #[test]
        fn pauses_stay_in_bounds(steps in prop::collection::vec((0..3_u64, 0..4_000_u64), 1..60)) {
            let start = Instant::now();
            let mut invisible = Invisible::new(TIMEOUT);
            let mut began: Option<(u64, Instant)> = None;
            let mut now = start;
            for (row, advance) in steps {
                now += Duration::from_millis(advance);
                match invisible.missing(at(row + 1), now) {
                    Pause::Began(pause) => {
                        prop_assert_eq!(pause, PAUSE_MIN);
                        began = Some((row, now));
                    }
                    Pause::Continued(pause) => {
                        prop_assert!((PAUSE_MIN..=PAUSE_MAX).contains(&pause));
                        let (waited_row, since) = began.unwrap();
                        prop_assert_eq!(waited_row, row);
                        prop_assert!(now - since < TIMEOUT);
                    }
                    Pause::TimedOut => {
                        let (waited_row, since) = began.take().unwrap();
                        prop_assert_eq!(waited_row, row);
                        prop_assert!(now - since >= TIMEOUT);
                    }
                }
            }
        }
    }
}
