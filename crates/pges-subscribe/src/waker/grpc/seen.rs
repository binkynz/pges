//! The highest values every leader announced.

use std::collections::BTreeMap;

use pges_core::{category, high_water, lsn, position};
use pges_watch_proto::v1;

/// Whether a value came from a leader with a higher fence than the one before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Term {
    New,
    Known,
}

/// The highest positions every leader announced.
#[derive(Debug, Default)]
pub(super) struct Seen {
    store: position::Position,
    categories: BTreeMap<category::CategoryId, position::Position>,
    lsn: Option<lsn::Lsn>,
    fence: Option<u64>,
}

impl Seen {
    /// Records the message's positions; `None`, recording nothing, if it holds a position above
    /// [`position::Position::MAX`].
    pub(super) fn record(&mut self, message: &v1::WatchResponse) -> Option<Term> {
        let high = message.high_water()?;
        self.store = self.store.max(high.store());
        self.lsn = self.lsn.max(high.lsn());
        for (id, at) in high.categories() {
            let newest = self.categories.entry(*id).or_default();
            *newest = (*newest).max(*at);
        }

        Some(match self.fence {
            Some(fence) if fence >= message.fence => Term::Known,
            Some(_) => {
                self.fence = Some(message.fence);
                Term::New
            }
            None => {
                self.fence = Some(message.fence);
                Term::Known
            }
        })
    }

    pub(super) fn high_water(&self) -> high_water::HighWater {
        high_water::HighWater::new(
            self.store,
            self.categories.iter().map(|(id, at)| (*id, *at)).collect(),
            self.lsn,
        )
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::waker::grpc::tests::{at, message};

    #[test]
    fn keeps_the_highest_positions_across_leaders() {
        let mut seen = Seen::default();

        assert_eq!(
            seen.record(&message(3, 10, &[(1, 10), (2, 4)], Some(100))),
            Some(Term::Known)
        );
        // A stale leader still streaming behind the new one.
        assert_eq!(
            seen.record(&message(2, 8, &[(1, 8), (3, 7)], Some(90))),
            Some(Term::Known)
        );
        assert_eq!(
            seen.record(&message(3, 11, &[(2, 11)], None)),
            Some(Term::Known)
        );
        assert_eq!(
            seen.record(&message(4, 11, &[], Some(120))),
            Some(Term::New)
        );
        // A position no sequencer sends is not recorded, and neither is its fence.
        assert_eq!(seen.record(&message(9, u64::MAX, &[], None)), None);
        assert_eq!(seen.record(&message(5, 11, &[], None)), Some(Term::New));

        let high = seen.high_water();
        assert_eq!(high.store(), at(11));
        assert_eq!(high.category(category::CategoryId::new(1)), at(10));
        assert_eq!(high.category(category::CategoryId::new(2)), at(11));
        assert_eq!(high.category(category::CategoryId::new(3)), at(7));
        assert_eq!(high.lsn(), Some(lsn::Lsn::new(120)));
    }

    fn messages() -> impl Strategy<Value = Vec<v1::WatchResponse>> {
        let message = (
            0_u64..5,
            0_u64..1000,
            prop::collection::vec((1_i32..6, 0_u64..1000), 0..6),
            prop::option::of(0_u64..1000),
        )
            .prop_map(|(fence, store, categories, lsn)| message(fence, store, &categories, lsn));

        prop::collection::vec(message, 1..40)
    }

    proptest! {
        /// Whatever order values arrive in, from whichever leaders, the reported high-water mark never goes
        /// down, and it covers every value received.
        #[test]
        fn never_goes_backwards(received in messages()) {
            let mut seen = Seen::default();
            let mut before = seen.high_water();

            for message in &received {
                seen.record(message);
                let now = seen.high_water();
                let value = message.high_water().unwrap();

                prop_assert!(now.store() >= before.store());
                prop_assert!(now.lsn() >= before.lsn());
                for (id, at) in before.categories() {
                    prop_assert!(now.category(*id) >= *at);
                }
                prop_assert!(now.store() >= value.store());
                prop_assert!(now.lsn() >= value.lsn());
                for (id, at) in value.categories() {
                    prop_assert!(now.category(*id) >= *at);
                }
                before = now;
            }
        }
    }
}
