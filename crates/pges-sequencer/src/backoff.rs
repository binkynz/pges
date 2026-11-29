//! A pause between tries that doubles after each one, up to a cap.

use std::time::Duration;

/// The pauses between tries: `min`, then twice the previous pause, never more than `max`. Plain state: the
/// caller sleeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Doubling {
    next: Duration,
    max: Duration,
}

impl Doubling {
    /// Pauses from `min` up to `max`.
    pub(crate) const fn new(min: Duration, max: Duration) -> Self {
        Self { next: min, max }
    }

    /// The pause before the next try.
    pub(crate) fn pause(&mut self) -> Duration {
        let pause = self.next;
        self.next = self.next.saturating_mul(2).min(self.max);

        pause
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn pauses_double_up_to_the_cap() {
        let ms = Duration::from_millis;
        let mut doubling = Doubling::new(ms(10), ms(100));

        let pauses: Vec<_> = std::iter::repeat_with(|| doubling.pause())
            .take(6)
            .collect();

        assert_eq!(pauses, [ms(10), ms(20), ms(40), ms(80), ms(100), ms(100)]);
    }

    proptest! {
        /// The first pause is the least, and each after it is the one before doubled, capped.
        #[test]
        fn pauses_grow_within_the_bounds(min_ms in 1_u64..1_000, max_ms in 1_u64..100_000, tries in 1_usize..80) {
            prop_assume!(min_ms <= max_ms);
            let (min, max) = (Duration::from_millis(min_ms), Duration::from_millis(max_ms));
            let mut doubling = Doubling::new(min, max);
            let mut previous = doubling.pause();
            prop_assert_eq!(previous, min);

            for _ in 1..tries {
                let pause = doubling.pause();
                prop_assert_eq!(pause, (previous * 2).min(max));
                previous = pause;
            }
        }
    }
}
