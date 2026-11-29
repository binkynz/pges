//! What a page does with the log rows it read: which it delivers, which it skips, where it cuts, and when it
//! reads again or fails instead. Pure: the reader looks everything up first.

use pges_core::position;

use crate::subscription;

/// What the reader found for one log row's commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Found {
    /// The commit, with its payload: delivered.
    Payload,
    /// The commit of another shard's stream: skipped.
    OtherShard,
    /// Not found; `deleted_commits` records it, so `delete_stream` deleted it: skipped.
    Deleted,
    /// Not found; retention dropped it from a category whose dropped commits the reader skips: skipped.
    Dropped,
    /// Not found, and nothing explains it. The commit may not be visible yet: its writer can still be
    /// waiting for a synchronous standby when a source sequences it. Never skipped.
    Missing,
}

/// One log row at or below the page's cut, in position order.
#[derive(Debug, Clone, Copy)]
pub(super) struct Row {
    pub(super) last_position: position::Position,
    pub(super) event_count: i16,
    pub(super) found: Found,
}

/// How the read's floor stands against the retention of the categories it checked.
#[derive(Debug)]
pub(super) enum Horizon {
    /// Nothing moved, or nothing was checked.
    Clear,
    /// Behind the horizon of a category whose dropped commits the reader does not skip.
    Behind(subscription::SubscribeError),
    /// A skipped category's start moved past the floor while the page was read.
    Moved,
}

/// What the page does.
#[derive(Debug)]
pub(super) enum Plan {
    /// Deliver the first `rows` rows (those with [`Found::Payload`]; the others are skipped) and move the
    /// cursor to `cut`.
    Deliver {
        cut: position::Position,
        rows: usize,
    },
    /// Read the page again at once: retention moved a start the read relied on.
    ReadAgain,
    /// The first row after the cursor names a commit that is missing for no known reason: read again
    /// after a pause, from the same cursor.
    Wait { position: position::Position },
    /// Stop with this error.
    Fail(subscription::SubscribeError),
}

/// The plan for a page read after `cursor` with merge cut `cut`, whose rows at or below the cut are `rows`.
///
/// A commit missing for no known reason ends the page just before it: the rows before it are delivered,
/// and the cut moves down to the position before the commit's first event, so the next page starts with it.
/// When no row comes before it, the page waits.
pub(super) fn plan(
    cursor: position::Position,
    cut: position::Position,
    horizon: Horizon,
    rows: &[Row],
) -> Plan {
    match horizon {
        Horizon::Behind(error) => return Plan::Fail(error),
        Horizon::Moved => return Plan::ReadAgain,
        Horizon::Clear => {}
    }

    let Some(first_missing) = rows.iter().position(|row| row.found == Found::Missing) else {
        return Plan::Deliver {
            cut,
            rows: rows.len(),
        };
    };
    let missing = rows[first_missing];
    let before = missing
        .last_position
        .get()
        .saturating_sub(u64::try_from(missing.event_count).unwrap_or_default());
    match position::Position::new(before) {
        Some(before) if before > cursor => Plan::Deliver {
            cut: before,
            rows: first_missing,
        },
        _ => Plan::Wait {
            position: missing.last_position,
        },
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(n: u64) -> position::Position {
        position::Position::new(n).unwrap()
    }

    fn row(last: u64, count: i16, found: Found) -> Row {
        Row {
            last_position: at(last),
            event_count: count,
            found,
        }
    }

    #[test]
    fn delivers_up_to_the_cut_and_skips_what_is_explained() {
        let rows = [
            row(2, 2, Found::Payload),
            row(3, 1, Found::Deleted),
            row(4, 1, Found::OtherShard),
            row(6, 2, Found::Dropped),
        ];

        let plan = plan(at(0), at(9), Horizon::Clear, &rows);

        assert!(matches!(plan, Plan::Deliver { cut, rows: 4 } if cut == at(9)));
    }

    #[test]
    fn stops_just_below_a_missing_commit() {
        let rows = [
            row(2, 2, Found::Payload),
            row(5, 3, Found::Missing),
            row(6, 1, Found::Payload),
        ];

        let plan = plan(at(0), at(9), Horizon::Clear, &rows);

        assert!(matches!(plan, Plan::Deliver { cut, rows: 1 } if cut == at(2)));
    }

    #[test]
    fn waits_when_the_first_row_is_missing() {
        let rows = [row(5, 3, Found::Missing), row(6, 1, Found::Payload)];

        let plan = plan(at(2), at(9), Horizon::Clear, &rows);

        assert!(matches!(plan, Plan::Wait { position } if position == at(5)));
    }

    #[test]
    fn retention_decides_before_the_rows() {
        let rows = [row(1, 1, Found::Missing)];
        let behind = subscription::SubscribeError::CursorBeforeHorizon {
            category: pges_core::category::CategoryId::new(1),
            cursor: at(0),
            horizon: at(4),
        };

        assert!(matches!(
            plan(at(0), at(1), Horizon::Behind(behind), &rows),
            Plan::Fail(subscription::SubscribeError::CursorBeforeHorizon { .. })
        ));
        assert!(matches!(
            plan(at(0), at(1), Horizon::Moved, &rows),
            Plan::ReadAgain
        ));
    }

    /// What became of one commit of the model's log.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fate {
        Visible,
        OtherShard,
        Deleted,
        Dropped,
        /// Not visible until the given read, then visible.
        VisibleFrom(usize),
    }

    fn fate() -> impl Strategy<Value = Fate> {
        prop_oneof![
            4 => Just(Fate::Visible),
            1 => Just(Fate::OtherShard),
            1 => Just(Fate::Deleted),
            1 => Just(Fate::Dropped),
            2 => (0..6_usize).prop_map(Fate::VisibleFrom),
        ]
    }

    /// Commits of 1 to 3 events, in position order.
    fn log() -> impl Strategy<Value = Vec<(i16, Fate)>> {
        prop::collection::vec((1..4_i16, fate()), 0..30)
    }

    proptest! {
        /// Reading page after page, with commits becoming visible over time, delivers every commit that has
        /// a payload exactly once and in order, never skips a commit before it is visible, and never moves the
        /// cursor past one; it waits only on a missing commit right after the cursor.
        #[test]
        fn never_skips_a_commit_that_is_not_visible_yet(
            log in log(),
            limit in 1..6_usize,
        ) {
            let mut last = 0_u64;
            let commits: Vec<(u64, i16, Fate)> = log
                .iter()
                .map(|(count, fate)| {
                    last += u64::try_from(*count).unwrap();
                    (last, *count, *fate)
                })
                .collect();
            let head = last;

            let mut cursor = 0_u64;
            let mut delivered = Vec::new();
            let mut reads = 0_usize;
            while cursor < head {
                prop_assert!(reads < 200, "no progress");
                let page: Vec<&(u64, i16, Fate)> = commits
                    .iter()
                    .filter(|(last, _, _)| *last > cursor)
                    .take(limit)
                    .collect();
                let cut = if page.len() == limit { page[page.len() - 1].0 } else { head };
                let rows: Vec<Row> = page
                    .iter()
                    .map(|(last, count, fate)| {
                        let found = match fate {
                            Fate::Visible => Found::Payload,
                            Fate::OtherShard => Found::OtherShard,
                            Fate::Deleted => Found::Deleted,
                            Fate::Dropped => Found::Dropped,
                            Fate::VisibleFrom(read) if reads >= *read => Found::Payload,
                            Fate::VisibleFrom(_) => Found::Missing,
                        };
                        row(*last, *count, found)
                    })
                    .collect();

                match plan(at(cursor), at(cut), Horizon::Clear, &rows) {
                    Plan::Deliver { cut, rows: taken } => {
                        prop_assert!(cut.get() > cursor);
                        prop_assert!(rows[..taken].iter().all(|row| row.found != Found::Missing));
                        prop_assert!(rows[taken..].iter().all(|row| row.last_position > cut));
                        delivered.extend(
                            rows[..taken]
                                .iter()
                                .filter(|row| row.found == Found::Payload)
                                .map(|row| row.last_position.get()),
                        );
                        cursor = cut.get();
                    }
                    Plan::Wait { position } => {
                        prop_assert_eq!(Some(position), rows.first().map(|row| row.last_position));
                        prop_assert_eq!(rows[0].found, Found::Missing);
                    }
                    other => prop_assert!(false, "unexpected {other:?}"),
                }
                reads += 1;
            }

            let expected: Vec<u64> = commits
                .iter()
                .filter(|(_, _, fate)| matches!(fate, Fate::Visible | Fate::VisibleFrom(_)))
                .map(|(last, _, _)| *last)
                .collect();
            prop_assert_eq!(delivered, expected);
        }
    }
}
