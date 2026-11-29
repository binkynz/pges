use uuid::Uuid;

use pges_core::{category, version};

use crate::{error, ident, store};

use super::{
    AppendError, StreamState,
    prepare::{CommitIdOrigin, Prepared, conflict, out_of_order},
    retry::Retry,
    to_i64,
};

/// Turns a database error from routing a commit to its partition into [`AppendError::NoPartition`].
///
/// Only an error that names `commits` or the category partition of one of the commits counts. `commits`
/// itself finds no partition only when a category's partition is missing. The category is then the commits'
/// one when they are all in one, and otherwise the one whose id the error's detail names; a detail that is
/// missing or names no category of the commits leaves the error as it is.
pub(crate) fn no_partition(
    error: AppendError,
    store: &store::Store,
    prepared: &[Prepared],
) -> AppendError {
    let AppendError::Database(database) = &error else {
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
        Some(unrouted) => AppendError::NoPartition {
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
    Fail(AppendError),
    CategoryMismatch(category::CategoryId),
    Retry(Retry),
}

/// Whether a unique violation is on the commits primary key (a leaf's `<leaf>_pkey`), not the per-leaf
/// `(stream_id, last_version)` index.
pub(super) fn is_commit_key(error: &sqlx::Error) -> bool {
    error::constraint(error).is_some_and(|name| name.ends_with("_pkey"))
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
///   [`NEW_COMMIT_ID_ATTEMPTS`]).
/// - Otherwise another append changed the stream while the statement ran (for example `Exact` racing the
///   creation): run it again, once.
pub(super) fn decide(classified: &Classified, prepared: &Prepared) -> Decision {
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
                Decision::Retry(Retry::Rerun)
            }
            _ => Decision::Fail(conflict(prepared, None)),
        };
    };

    if category_id != prepared.category.id {
        return Decision::CategoryMismatch(category_id);
    }
    match StreamState::from_code(state) {
        Some(StreamState::Archived) => {
            return Decision::Fail(AppendError::StreamArchived(prepared.stream_id));
        }
        Some(StreamState::Deleted) => {
            return Decision::Fail(AppendError::StreamDeleted(prepared.stream_id));
        }
        Some(StreamState::Active) | None => {}
    }
    match prepared.expected {
        version::ExpectedVersion::Exact(expected) if to_i64(expected) != version => {
            return Decision::Fail(conflict(prepared, Some(version)));
        }
        version::ExpectedVersion::NoStream => {
            return Decision::Fail(conflict(prepared, Some(version)));
        }
        _ => {}
    }
    if prepared.commit_id.as_uuid() <= last_commit_id {
        return match prepared.origin {
            CommitIdOrigin::Caller => Decision::Fail(out_of_order(prepared)),
            CommitIdOrigin::Generated => Decision::Retry(Retry::NewCommitId),
        };
    }

    // The stream now matches what the append expected, so another append changed it while the statement
    // ran (for example an Exact append racing the stream's creation). Running it again decides.
    Decision::Retry(Retry::Rerun)
}

#[cfg(test)]
mod tests {
    use pges_core::version;

    use super::*;
    use crate::append::prepare::{JOBS_ID, prepared};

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
}
