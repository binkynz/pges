//! When the outbox source drains and when it rechecks the queues. Plain state: the caller listens, probes and
//! drains.

use std::time::Duration;

use tokio::time::Instant;

/// The least time the listening connection gets to answer a recheck; it gets the recheck interval if that
/// is longer.
const MIN_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Whether a drain may find commits, and the deadlines of the recheck that runs while none is expected.
#[derive(Debug)]
pub(super) struct Schedule {
    backlog: Backlog,
    recheck_at: Option<Instant>,
    /// Kept across calls: the sequencer drops `ready` to renew its lease, more often than this deadline may
    /// be, and the recheck that follows must not start the clock again.
    answer_by: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Backlog {
    /// The last drain took everything it saw.
    Drained,
    /// More rows may be waiting: the last drain was full, or the source was just opened.
    Unknown,
}

impl Schedule {
    /// A schedule that drains first.
    pub(super) fn new() -> Self {
        Self {
            backlog: Backlog::Unknown,
            recheck_at: None,
            answer_by: None,
        }
    }

    /// Commits may be waiting that no drain saw: a notification came, a store or a listening connection is
    /// new, or a recheck found some.
    pub(super) fn missed(&mut self) {
        self.backlog = Backlog::Unknown;
    }

    /// A drain ended with `backlog`.
    pub(super) fn drained(&mut self, backlog: Backlog) {
        self.backlog = backlog;
    }

    /// Whether to drain now. If so, the recheck deadlines start again after the drain.
    pub(super) fn drain_now(&mut self) -> bool {
        if self.backlog == Backlog::Drained {
            return false;
        }

        self.recheck_at = None;
        self.answer_by = None;
        true
    }

    /// When the queues are next rechecked: `interval` after the first wait without a drain.
    pub(super) fn recheck_at(&mut self, interval: Duration, now: Instant) -> Instant {
        *self.recheck_at.get_or_insert(now + interval)
    }

    /// Whether the recheck is due at `now`.
    pub(super) fn recheck_due(&self, now: Instant) -> bool {
        self.recheck_at.is_some_and(|at| now >= at)
    }

    /// The recheck ran: the next one is `interval` after the next wait.
    pub(super) fn rechecked(&mut self) {
        self.recheck_at = None;
    }

    /// How long the recheck that starts at `now` may take: `interval`, at least [`MIN_PROBE_TIMEOUT`],
    /// from the first try, however often it is dropped and started again.
    pub(super) fn answer_by(&mut self, interval: Duration, now: Instant) -> Instant {
        *self
            .answer_by
            .get_or_insert_with(|| now + interval.max(MIN_PROBE_TIMEOUT))
    }

    /// The recheck's probe returned or timed out.
    pub(super) fn answered(&mut self) {
        self.answer_by = None;
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const INTERVAL: Duration = Duration::from_secs(1);

    #[test]
    fn a_new_schedule_drains_first_and_then_waits_for_a_miss() {
        let mut schedule = Schedule::new();

        assert!(schedule.drain_now());
        schedule.drained(Backlog::Unknown);
        assert!(schedule.drain_now());
        schedule.drained(Backlog::Drained);
        assert!(!schedule.drain_now());
        schedule.missed();
        assert!(schedule.drain_now());
    }

    #[test]
    fn the_recheck_comes_an_interval_after_the_first_wait_and_survives_dropped_waits() {
        let now = Instant::now();
        let mut schedule = Schedule::new();
        schedule.drained(Backlog::Drained);
        assert!(!schedule.recheck_due(now + INTERVAL * 100));

        assert_eq!(schedule.recheck_at(INTERVAL, now), now + INTERVAL);
        // A later wait, after the sequencer dropped `ready`, keeps the deadline.
        let later = now + Duration::from_millis(700);
        assert_eq!(schedule.recheck_at(INTERVAL, later), now + INTERVAL);
        assert!(!schedule.recheck_due(later));
        assert!(schedule.recheck_due(now + INTERVAL));

        schedule.rechecked();
        assert_eq!(schedule.recheck_at(INTERVAL, later), later + INTERVAL);
    }

    #[test]
    fn a_drain_starts_the_recheck_deadlines_again() {
        let now = Instant::now();
        let mut schedule = Schedule::new();
        schedule.drained(Backlog::Drained);
        schedule.recheck_at(INTERVAL, now);
        schedule.answer_by(INTERVAL, now);

        schedule.missed();
        assert!(schedule.drain_now());
        let later = now + Duration::from_secs(5);
        assert_eq!(schedule.recheck_at(INTERVAL, later), later + INTERVAL);
        assert_eq!(schedule.answer_by(INTERVAL, later), later + INTERVAL);
    }

    #[test]
    fn the_probe_gets_at_least_a_second() {
        let now = Instant::now();
        let mut schedule = Schedule::new();

        assert_eq!(
            schedule.answer_by(Duration::from_millis(10), now),
            now + MIN_PROBE_TIMEOUT
        );
        schedule.answered();
        assert_eq!(
            schedule.answer_by(Duration::from_secs(3), now),
            now + Duration::from_secs(3)
        );
    }

    proptest! {
        /// However often the recheck is dropped and started again, its deadline is the first try's, until
        /// the probe answers.
        #[test]
        fn the_probe_deadline_holds_until_it_answers(
            interval_ms in 1_u64..5_000,
            tries in prop::collection::vec((0_u64..3_000, any::<bool>()), 1..30),
        ) {
            let interval = Duration::from_millis(interval_ms);
            let start = Instant::now();
            let mut schedule = Schedule::new();
            let mut now = start;
            let mut first: Option<Instant> = None;

            for (step_ms, answers) in tries {
                now += Duration::from_millis(step_ms);
                let answer_by = schedule.answer_by(interval, now);
                let expected = *first.get_or_insert(now + interval.max(MIN_PROBE_TIMEOUT));
                prop_assert_eq!(answer_by, expected);
                if answers {
                    schedule.answered();
                    first = None;
                }
            }
        }
    }
}
