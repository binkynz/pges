//! What an append's outcome means: the SQLSTATEs its statements raise, a routing error, and a missing row.

use uuid::Uuid;

use pges_core::{category, version};

use crate::{
    admin, append,
    append::{prepare, retry},
    error, ident, store,
};

/// SQLSTATE `pges.check_commit_id` raises for a commit id further from the database clock than the writer's
/// `max_clock_skew` (`append/head.sql`).
const COMMIT_ID_SKEW: &str = "PGE01";

/// SQLSTATE 23505: a unique index rejected the row.
const UNIQUE_VIOLATION: &str = "23505";

/// The suffix of the primary key of a `commits` leaf, the one unique index on commit ids.
const COMMIT_KEY_SUFFIX: &str = "_pkey";

/// What an error from an append's statements means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StatementError {
    /// The commit id's timestamp is too far from the database clock.
    CommitIdSkew,
    /// The commit id is already in `commits`.
    DuplicateCommit,
    /// A lock wait hit `lock_timeout`.
    LockNotAvailable,
    /// Anything else, reported as it is.
    Other,
}

impl StatementError {
    pub(super) fn of(error: &sqlx::Error) -> Self {
        Self::from_parts(error::sqlstate(error).as_deref(), error::constraint(error))
    }

    /// The meaning of a SQLSTATE and the constraint the error names.
    fn from_parts(sqlstate: Option<&str>, constraint: Option<&str>) -> Self {
        match sqlstate {
            Some(COMMIT_ID_SKEW) => Self::CommitIdSkew,
            Some(UNIQUE_VIOLATION) if constraint.is_some_and(is_commit_key) => {
                Self::DuplicateCommit
            }
            Some(admin::LOCK_NOT_AVAILABLE) => Self::LockNotAvailable,
            _ => Self::Other,
        }
    }
}

/// Whether a unique constraint is the commits primary key (a leaf's `<leaf>_pkey`), not the per-leaf
/// `(stream_id, last_version)` index.
fn is_commit_key(constraint: &str) -> bool {
    constraint.ends_with(COMMIT_KEY_SUFFIX)
}

/// Turns a database error from routing a commit to its partition into [`append::AppendError::NoPartition`].
///
/// Only an error that names `commits` or the category partition of one of the commits counts. `commits`
/// itself finds no partition only when a category's partition is missing. The category is then the commits'
/// one when they are all in one, and otherwise the one whose id the error's detail names; a detail that is
/// missing or names no category of the commits leaves the error as it is.
pub(crate) fn no_partition(
    error: append::AppendError,
    store: &store::Store,
    prepared: &[prepare::Prepared],
) -> append::AppendError {
    let append::AppendError::Database(database) = &error else {
        return error;
    };
    let Some(table) = database.unrouted_table(store.name().as_str()) else {
        return error;
    };

    let in_partition = prepared
        .iter()
        .find(|p| table == ident::category_partition(p.category.name.as_str()));
    let in_commits = || {
        let first = prepared.first()?;
        if table != "commits" {
            return None;
        }
        if prepared.iter().all(|p| p.category.id == first.category.id) {
            return Some(first);
        }

        let id = database.unrouted_key("category_id")?.parse::<i32>().ok()?;
        prepared.iter().find(|p| p.category.id.get() == id)
    };
    match in_partition.or_else(in_commits) {
        Some(unrouted) => append::AppendError::NoPartition {
            category: unrouted.category.name,
            commit_id: unrouted.commit_id,
        },
        None => error,
    }
}

/// What the classification query (`append/classify.sql`) saw.
#[derive(Debug, Clone, Default)]
pub(super) struct Classified {
    pub(super) version: Option<i64>,
    pub(super) state: Option<i16>,
    pub(super) category_id: Option<category::CategoryId>,
    pub(super) last_commit_id: Option<Uuid>,
    pub(super) done: Option<i64>,
}

#[derive(Debug)]
pub(super) enum Decision {
    Done(i64),
    Fail(append::AppendError),
    CategoryMismatch(category::CategoryId),
    Retry(retry::Retry),
}

/// What to do after an append returned no row, from what the classification query saw. In order:
///
/// - `done` is set: a retry of an append that already succeeded; return its result as deduplicated.
/// - No stream, expected `Any` or `NoStream`: the append raced the stream's creation (the statement's
///   snapshot could not see the other insert); run it again, once.
/// - No stream, expected `Exact`: a conflict with no actual version.
/// - Another category: a category mismatch.
/// - Archived or deleted: `StreamArchived` or `StreamDeleted`.
/// - Version differs from `Exact`, or the stream exists for `NoStream`: a conflict with the actual version.
/// - Commit id at or below `last_commit_id`: `CommitIdOutOfOrder` for a caller's id; for a generated one,
///   lock the stream and run again with a new id above `last_commit_id` (at most
///   [`retry::NEW_COMMIT_ID_ATTEMPTS`]).
/// - Otherwise another append changed the stream while the statement ran (for example `Exact` racing the
///   creation): run it again, once.
pub(super) fn decide(classified: &Classified, prepared: &prepare::Prepared) -> Decision {
    if let Some(last) = classified.done {
        return Decision::Done(last);
    }

    let (Some(version), Some(state), Some(category_id), Some(last_commit_id)) = (
        classified.version,
        classified.state,
        classified.category_id,
        classified.last_commit_id,
    ) else {
        return match prepared.expected {
            // The stream's creation raced this append: the statement's snapshot could not see it.
            version::ExpectedVersion::Any | version::ExpectedVersion::NoStream => {
                Decision::Retry(retry::Retry::Rerun)
            }
            _ => Decision::Fail(prepared.conflict(None)),
        };
    };

    if category_id != prepared.category.id {
        return Decision::CategoryMismatch(category_id);
    }
    match append::StreamState::from_code(state) {
        Some(append::StreamState::Archived) => {
            return Decision::Fail(append::AppendError::StreamArchived(prepared.stream_id));
        }
        Some(append::StreamState::Deleted) => {
            return Decision::Fail(append::AppendError::StreamDeleted(prepared.stream_id));
        }
        Some(append::StreamState::Active) | None => {}
    }
    match prepared.expected {
        version::ExpectedVersion::Exact(expected) if append::to_i64(expected) != version => {
            return Decision::Fail(prepared.conflict(Some(version)));
        }
        version::ExpectedVersion::NoStream => {
            return Decision::Fail(prepared.conflict(Some(version)));
        }
        _ => {}
    }
    if prepared.commit_id.as_uuid() <= last_commit_id {
        return match prepared.origin {
            prepare::CommitIdOrigin::Caller => Decision::Fail(prepared.out_of_order()),
            prepare::CommitIdOrigin::Generated => Decision::Retry(retry::Retry::NewCommitId),
        };
    }

    // The stream now matches what the append expected, so another append changed it while the statement
    // ran (for example an Exact append racing the stream's creation). Running it again decides.
    Decision::Retry(retry::Retry::Rerun)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::append::{
        AppendError,
        prepare::{CommitIdOrigin, JOBS_ID, prepared},
        retry::Retry,
    };

    const OTHER_ID: category::CategoryId = category::CategoryId::new(4);

    fn existing(version: i64, state: i16, last_commit_id: Uuid) -> Classified {
        Classified {
            version: Some(version),
            state: Some(state),
            category_id: Some(JOBS_ID),
            last_commit_id: Some(last_commit_id),
            done: None,
        }
    }

    fn exact(n: u64) -> version::ExpectedVersion {
        version::ExpectedVersion::Exact(version::Version::new(n).unwrap())
    }

    /// [`decide`], one assertion per case, in order.
    #[test]
    fn classification_follows_the_table() {
        let older = Uuid::now_v7();
        let p = prepared(exact(2), CommitIdOrigin::Caller);

        let done = Classified {
            done: Some(7),
            ..existing(9, 2, older)
        };
        assert!(matches!(decide(&done, &p), Decision::Done(7)));

        let missing = Classified::default();
        let any = prepared(version::ExpectedVersion::Any, CommitIdOrigin::Generated);
        assert!(matches!(
            decide(&missing, &any),
            Decision::Retry(Retry::Rerun)
        ));
        assert!(matches!(
            decide(&missing, &p),
            Decision::Fail(AppendError::Conflict { actual: None, .. })
        ));

        let other_category = Classified {
            category_id: Some(OTHER_ID),
            ..existing(2, 0, older)
        };
        assert!(matches!(
            decide(&other_category, &p),
            Decision::CategoryMismatch(id) if id == OTHER_ID
        ));

        assert!(matches!(
            decide(&existing(2, 1, older), &p),
            Decision::Fail(AppendError::StreamArchived(_))
        ));
        assert!(matches!(
            decide(&existing(2, 2, older), &p),
            Decision::Fail(AppendError::StreamDeleted(_))
        ));

        assert!(matches!(
            decide(&existing(5, 0, older), &p),
            Decision::Fail(AppendError::Conflict { actual: Some(a), .. }) if a.get() == 5
        ));
        let no_stream = prepared(version::ExpectedVersion::NoStream, CommitIdOrigin::Caller);
        assert!(matches!(
            decide(&existing(1, 0, older), &no_stream),
            Decision::Fail(AppendError::Conflict { actual: Some(a), .. }) if a.get() == 1
        ));

        let generated = prepared(exact(2), CommitIdOrigin::Generated);
        let newer = Uuid::now_v7();
        assert!(matches!(
            decide(&existing(2, 0, newer), &p),
            Decision::Fail(AppendError::CommitIdOutOfOrder { .. })
        ));
        assert!(matches!(
            decide(&existing(2, 0, newer), &generated),
            Decision::Retry(Retry::NewCommitId)
        ));

        // Matches every expectation: a concurrent append changed the stream while the statement ran.
        assert!(matches!(
            decide(&existing(2, 0, older), &p),
            Decision::Retry(Retry::Rerun)
        ));
    }

    /// Each SQLSTATE an append handles, and what it means.
    #[test]
    fn statement_errors_follow_the_table() {
        let table = [
            (Some("PGE01"), None, StatementError::CommitIdSkew),
            (
                Some("PGE01"),
                Some("commits_x_pkey"),
                StatementError::CommitIdSkew,
            ),
            (
                Some("23505"),
                Some("commits_jobs_20260101_pkey"),
                StatementError::DuplicateCommit,
            ),
            (
                Some("23505"),
                Some("commits_jobs_20260101_stream_id_last_version_key"),
                StatementError::Other,
            ),
            (Some("23505"), None, StatementError::Other),
            (Some("55P03"), None, StatementError::LockNotAvailable),
            (Some("23514"), None, StatementError::Other),
            (Some("40P01"), None, StatementError::Other),
            (None, None, StatementError::Other),
            (None, Some("x_pkey"), StatementError::Other),
        ];

        for (sqlstate, constraint, meaning) in table {
            assert_eq!(
                StatementError::from_parts(sqlstate, constraint),
                meaning,
                "{sqlstate:?} {constraint:?}"
            );
        }
    }

    #[test]
    fn errors_without_a_sqlstate_are_other() {
        let error = sqlx::Error::Io(std::io::Error::other("reset"));

        assert_eq!(StatementError::of(&error), StatementError::Other);
    }

    fn expected() -> impl Strategy<Value = version::ExpectedVersion> {
        prop_oneof![
            Just(version::ExpectedVersion::Any),
            Just(version::ExpectedVersion::NoStream),
            (1_u64..10)
                .prop_map(|n| version::ExpectedVersion::Exact(version::Version::new(n).unwrap())),
        ]
    }

    fn origin() -> impl Strategy<Value = CommitIdOrigin> {
        prop_oneof![
            Just(CommitIdOrigin::Caller),
            Just(CommitIdOrigin::Generated)
        ]
    }

    fn classified() -> impl Strategy<Value = Classified> {
        (
            proptest::option::of(1_i64..10),
            proptest::option::of(-1_i16..4),
            proptest::option::of(prop_oneof![Just(JOBS_ID), Just(OTHER_ID)]),
            proptest::option::of(any::<u128>().prop_map(Uuid::from_u128)),
            proptest::option::of(1_i64..10),
        )
            .prop_map(
                |(version, state, category_id, last_commit_id, done)| Classified {
                    version,
                    state,
                    category_id,
                    last_commit_id,
                    done,
                },
            )
    }

    proptest! {
        /// A commit the stream already holds is always reported as done, whatever else the query saw; a
        /// caller's commit id is never replaced; and an exact expectation that sees no stream never retries.
        #[test]
        fn decisions_keep_their_invariants(
            classified in classified(),
            expected in expected(),
            origin in origin(),
        ) {
            let p = prepared(expected, origin);
            let decision = decide(&classified, &p);

            if let Some(last) = classified.done {
                prop_assert!(matches!(decision, Decision::Done(l) if l == last));
            }
            if origin == CommitIdOrigin::Caller {
                prop_assert!(!matches!(decision, Decision::Retry(Retry::NewCommitId)));
            }
            if classified.done.is_none()
                && classified.version.is_none()
                && let version::ExpectedVersion::Exact(_) = expected
            {
                prop_assert!(
                    matches!(decision, Decision::Fail(AppendError::Conflict { actual: None, .. })),
                    "{decision:?}"
                );
            }
        }
    }
}
