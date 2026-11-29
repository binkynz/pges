//! Retention: where each category's horizon and start stand against the read, and which missing commits
//! retention dropped.

use std::collections::{HashMap, HashSet};

use uuid::Uuid;

use pges_core::{category, position};

use crate::{read, sql::statement, subscription};

use super::fetch;

impl read::Reader {
    /// The log rows of `missing`, whose commit the fetch did not return, whose commit retention dropped from
    /// a category whose dropped commits the reader skips: the row is at or below the category's horizon,
    /// and the horizon at or below `skip_through`. Read after the commits: retention raises the horizon
    /// before it drops them.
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
        let retained = self.retained(&ids).await?;

        Ok(missing
            .iter()
            .filter(|row| {
                retained.get(&row.category_id).is_some_and(|retained| {
                    self.skips(retained.horizon) && row.last_position <= retained.horizon
                })
            })
            .map(|row| (row.category_id, row.commit_id))
            .collect())
    }

    /// The log statement of the whole store returns no rows for a cursor behind the highest horizon of any
    /// category it does not skip; tell that apart from being caught up.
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
            .await?;
        let Some(row) = row else {
            return Ok(());
        };

        let horizon = read::to_position(row.horizon_position)?;
        if horizon > cursor {
            return Err(subscription::SubscribeError::CursorBeforeHorizon {
                category: category::CategoryId::new(row.category_id),
                cursor,
                horizon,
            });
        }

        Ok(())
    }

    /// The read statement returns no rows for a cursor behind a category's horizon, or for a category whose
    /// dropped commits the reader skips, behind its start. For the categories that returned none or missed
    /// a commit, each with the position it was read after, tell that apart from being caught up: the first
    /// whose horizon is above that position, as
    /// [`CursorBeforeHorizon`](subscription::SubscribeError::CursorBeforeHorizon), or else
    /// [`Passed::Skipped`] if a skipped category's start is.
    pub(super) async fn passed_horizon(
        &self,
        empty: &[(category::CategoryId, position::Position)],
    ) -> Result<Option<Passed>, subscription::SubscribeError> {
        if empty.is_empty() {
            return Ok(None);
        }

        let ids: Vec<i32> = empty.iter().map(|(id, _)| id.get()).collect();
        let retained = self.retained(&ids).await?;
        let mut passed = None;
        for (id, read_after) in empty {
            let Some(retained) = retained.get(id) else {
                continue;
            };
            if !self.skips(retained.horizon) {
                if retained.horizon > *read_after {
                    return Ok(Some(Passed::Behind(
                        subscription::SubscribeError::CursorBeforeHorizon {
                            category: *id,
                            cursor: *read_after,
                            horizon: retained.horizon,
                        },
                    )));
                }
            } else if retained.start > *read_after {
                passed = Some(Passed::Skipped);
            }
        }

        Ok(passed)
    }

    /// For each category, in order, `cursor`, or for a category whose dropped commits the reader skips, its
    /// start position when that is higher.
    pub(super) async fn start_floors(
        &self,
        cursor: position::Position,
    ) -> Result<Vec<position::Position>, subscription::SubscribeError> {
        let ids: Vec<i32> = self.categories.iter().map(|c| c.id.get()).collect();
        let retained = self.retained(&ids).await?;

        Ok(self
            .categories
            .iter()
            .map(|category| match retained.get(&category.id) {
                Some(retained) if self.skips(retained.horizon) => cursor.max(retained.start),
                _ => cursor,
            })
            .collect())
    }

    /// The retention horizon and start position of the categories `ids`.
    pub(super) async fn retained(
        &self,
        ids: &[i32],
    ) -> Result<HashMap<category::CategoryId, Retained>, subscription::SubscribeError> {
        let rows = self
            .sql
            .horizons
            .bind(statement::horizons::Params { category_ids: ids })
            .fetch_all(&self.pool)
            .await?;
        let mut retained = HashMap::with_capacity(rows.len());
        for row in rows {
            retained.insert(
                category::CategoryId::new(row.category_id),
                Retained {
                    horizon: read::to_position(row.horizon_position)?,
                    start: read::to_position(row.start_position)?,
                },
            );
        }

        Ok(retained)
    }

    /// Whether the reader skips the commits retention dropped from a category with this horizon.
    pub(super) fn skips(&self, horizon: position::Position) -> bool {
        horizon <= self.skip_through
    }
}

/// A category's retention horizon and start position.
#[derive(Debug, Clone, Copy)]
pub(super) struct Retained {
    pub(super) horizon: position::Position,
    pub(super) start: position::Position,
}

/// How a read's cursor stands against a category's retention.
#[derive(Debug)]
pub(super) enum Passed {
    /// Behind the horizon of a category whose dropped commits the reader does not skip.
    Behind(subscription::SubscribeError),
    /// Behind the start of a category whose dropped commits the reader skips: read again from it.
    Skipped,
}
