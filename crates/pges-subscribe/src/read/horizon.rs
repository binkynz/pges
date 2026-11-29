//! Retention: where each category's horizon and start stand against the read, and which missing commits
//! retention dropped.

use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use pges_core::{category, position};
use pges_postgres::error::DbResult as _;

use crate::{read, sql::statement, subscription};

use super::fetch;

impl read::Reader {
    /// The log rows of `missing`, whose commit the fetch did not return, whose commit retention dropped from
    /// a category whose dropped commits the reader skips ([`Retention::dropped`]). Read after the commits:
    /// retention raises the horizon before it drops them.
    pub(super) async fn dropped_commits(
        &self,
        cursor: position::Position,
        missing: &[&fetch::LogRow],
    ) -> Result<HashSet<(category::CategoryId, Uuid)>, subscription::SubscribeError> {
        // Past `skip_through`, every row is above the horizon of each skipped category.
        if cursor >= self.skip_through {
            return Ok(HashSet::new());
        }
        if missing.is_empty() {
            return Ok(HashSet::new());
        }

        let mut ids: Vec<i32> = missing.iter().map(|row| row.category_id.get()).collect();
        ids.sort_unstable();
        ids.dedup();
        let retention = self.retention(&ids).await?;

        Ok(missing
            .iter()
            .filter(|row| retention.dropped(row.category_id, row.last_position))
            .map(|row| (row.category_id, row.commit_id))
            .collect())
    }

    /// The log statement of the whole store returns no rows for a cursor behind the highest horizon of any
    /// category it does not skip; tell that apart from being caught up ([`check_highest`]).
    pub(super) async fn check_highest_horizon(
        &self,
        cursor: position::Position,
    ) -> Result<(), subscription::SubscribeError> {
        let row = self
            .sql
            .highest_horizon
            .bind(statement::highest_horizon::Params {
                skip_through: read::to_i64(self.skip_through),
            })
            .fetch_optional(&self.pool)
            .await
            .db()?;
        let Some(row) = row else {
            return Ok(());
        };

        let horizon = read::to_position(row.horizon_position)?;

        check_highest(cursor, category::CategoryId::new(row.category_id), horizon)
    }

    /// The read statement returns no rows for a cursor behind a category's horizon, or for a category whose
    /// dropped commits the reader skips, behind its start. For the categories that returned none or missed
    /// a commit, each with the position it was read after, tell that apart from being caught up
    /// ([`Retention::passed`]).
    pub(super) async fn passed_horizon(
        &self,
        empty: &[(category::CategoryId, position::Position)],
    ) -> Result<Option<Passed>, subscription::SubscribeError> {
        if empty.is_empty() {
            return Ok(None);
        }

        let ids: Vec<i32> = empty.iter().map(|(id, _)| id.get()).collect();

        Ok(self.retention(&ids).await?.passed(empty))
    }

    /// For each category, in order, the position to read it after ([`Retention::floor`]).
    pub(super) async fn start_floors(
        &self,
        cursor: position::Position,
    ) -> Result<Vec<position::Position>, subscription::SubscribeError> {
        let ids = self.categories.ids();
        let retention = self.retention(&ids).await?;

        Ok(self
            .categories
            .iter()
            .map(|category| retention.floor(category.id, cursor))
            .collect())
    }

    /// The retention horizon and start position of the categories `ids`.
    async fn retention(&self, ids: &[i32]) -> Result<Retention, subscription::SubscribeError> {
        let rows = self
            .sql
            .horizons
            .bind(statement::horizons::Params { category_ids: ids })
            .fetch_all(&self.pool)
            .await
            .db()?;
        let mut categories = HashMap::with_capacity(rows.len());
        for row in rows {
            categories.insert(
                category::CategoryId::new(row.category_id),
                Retained {
                    horizon: read::to_position(row.horizon_position)?,
                    start: read::to_position(row.start_position)?,
                },
            );
        }

        Ok(Retention {
            skip_through: self.skip_through,
            categories,
        })
    }
}

/// The retention of some categories, against the position through which the reader skips what retention
/// dropped (`Reader::skip_through`).
#[derive(Debug)]
struct Retention {
    skip_through: position::Position,
    categories: HashMap<category::CategoryId, Retained>,
}

impl Retention {
    /// Whether the reader skips the commits retention dropped from a category with this horizon.
    fn skips(&self, horizon: position::Position) -> bool {
        horizon <= self.skip_through
    }

    /// Whether retention dropped the commit of a log row of `category` at `last_position`, from a category
    /// whose dropped commits the reader skips: the row is at or below the category's horizon, and the
    /// horizon at or below `skip_through`.
    fn dropped(&self, category: category::CategoryId, last_position: position::Position) -> bool {
        self.categories.get(&category).is_some_and(|retained| {
            self.skips(retained.horizon) && last_position <= retained.horizon
        })
    }

    /// The position to read `category` after: `cursor`, or for a category whose dropped commits the reader
    /// skips, its start position when that is higher.
    fn floor(
        &self,
        category: category::CategoryId,
        cursor: position::Position,
    ) -> position::Position {
        match self.categories.get(&category) {
            Some(retained) if self.skips(retained.horizon) => cursor.max(retained.start),
            _ => cursor,
        }
    }

    /// For categories each read after a position: the first whose horizon is above it, among those whose
    /// dropped commits the reader does not skip, as
    /// [`CursorBeforeHorizon`](subscription::SubscribeError::CursorBeforeHorizon), or else
    /// [`Passed::Skipped`] if a skipped category's start is above it.
    fn passed(&self, read: &[(category::CategoryId, position::Position)]) -> Option<Passed> {
        let mut passed = None;
        for (id, read_after) in read {
            let Some(retained) = self.categories.get(id) else {
                continue;
            };
            if !self.skips(retained.horizon) {
                if retained.horizon > *read_after {
                    return Some(Passed::Behind(
                        subscription::SubscribeError::CursorBeforeHorizon {
                            category: *id,
                            cursor: *read_after,
                            horizon: retained.horizon,
                        },
                    ));
                }
            } else if retained.start > *read_after {
                passed = Some(Passed::Skipped);
            }
        }

        passed
    }
}

/// [`CursorBeforeHorizon`](subscription::SubscribeError::CursorBeforeHorizon) if `horizon`, the highest
/// horizon of `category` among the categories the reader does not skip, is above `cursor`.
fn check_highest(
    cursor: position::Position,
    category: category::CategoryId,
    horizon: position::Position,
) -> Result<(), subscription::SubscribeError> {
    if horizon > cursor {
        return Err(subscription::SubscribeError::CursorBeforeHorizon {
            category,
            cursor,
            horizon,
        });
    }

    Ok(())
}

/// A category's retention horizon and start position.
#[derive(Debug, Clone, Copy)]
struct Retained {
    horizon: position::Position,
    start: position::Position,
}

/// How a read's cursor stands against a category's retention.
#[derive(Debug)]
pub(super) enum Passed {
    /// Behind the horizon of a category whose dropped commits the reader does not skip.
    Behind(subscription::SubscribeError),
    /// Behind the start of a category whose dropped commits the reader skips: read again from it.
    Skipped,
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    fn id(n: i32) -> category::CategoryId {
        category::CategoryId::new(n)
    }

    /// Category 1 is skipped (horizon 10, start 12), category 2 is not (horizon 30, start 31), for a reader
    /// that skips through 20.
    fn retention() -> Retention {
        Retention {
            skip_through: at(20),
            categories: HashMap::from([
                (
                    id(1),
                    Retained {
                        horizon: at(10),
                        start: at(12),
                    },
                ),
                (
                    id(2),
                    Retained {
                        horizon: at(30),
                        start: at(31),
                    },
                ),
            ]),
        }
    }

    #[test]
    fn only_rows_of_skipped_categories_at_or_below_their_horizon_were_dropped() {
        let retention = retention();

        assert!(retention.dropped(id(1), at(10)));
        assert!(!retention.dropped(id(1), at(11)));
        assert!(!retention.dropped(id(2), at(5)));
        assert!(!retention.dropped(id(3), at(1)));
    }

    #[test]
    fn a_skipped_category_is_read_after_its_start() {
        let retention = retention();

        assert_eq!(retention.floor(id(1), at(3)), at(12));
        assert_eq!(retention.floor(id(1), at(15)), at(15));
        assert_eq!(retention.floor(id(2), at(3)), at(3));
        assert_eq!(retention.floor(id(3), at(3)), at(3));
    }

    #[test]
    fn a_read_behind_a_kept_horizon_fails() {
        let passed = retention().passed(&[(id(1), at(12)), (id(2), at(29))]);

        assert!(matches!(
            passed,
            Some(Passed::Behind(subscription::SubscribeError::CursorBeforeHorizon {
                category,
                cursor,
                horizon,
            })) if category == id(2) && cursor == at(29) && horizon == at(30)
        ));
    }

    #[test]
    fn a_read_behind_a_skipped_start_reads_again() {
        let retention = retention();

        assert!(matches!(
            retention.passed(&[(id(1), at(11)), (id(2), at(30))]),
            Some(Passed::Skipped)
        ));
        assert!(
            retention
                .passed(&[(id(1), at(12)), (id(2), at(30))])
                .is_none()
        );
        assert!(retention.passed(&[(id(3), at(0))]).is_none());
    }

    #[test]
    fn the_highest_horizon_fails_a_cursor_behind_it() {
        assert!(check_highest(at(9), id(1), at(9)).is_ok());
        assert!(matches!(
            check_highest(at(8), id(1), at(9)),
            Err(subscription::SubscribeError::CursorBeforeHorizon { .. })
        ));
    }

    proptest! {
        /// A category's floor is never below the cursor, and is above it only for a skipped category whose
        /// start is; a row the reader takes as dropped is never above the skip position.
        #[test]
        fn floors_and_drops_follow_the_skip_position(
            skip_through in 0..50_u64,
            horizon in 0..50_u64,
            start in 0..60_u64,
            cursor in 0..60_u64,
            row in 1..60_u64,
        ) {
            let retention = Retention {
                skip_through: at(skip_through),
                categories: HashMap::from([(id(1), Retained { horizon: at(horizon), start: at(start) })]),
            };
            let skipped = horizon <= skip_through;

            let floor = retention.floor(id(1), at(cursor));

            prop_assert!(floor >= at(cursor));
            prop_assert_eq!(floor > at(cursor), skipped && start > cursor);
            if retention.dropped(id(1), at(row)) {
                prop_assert!(row <= skip_through);
            }
        }
    }
}
