//! How often an append runs again: after a race on its stream, with a new commit id, or on a new connection.

use crate::{append, append::prepare};

/// How many times an append with a crate-generated commit id may run again with a new id because the
/// stream's last commit id was at or above it. The new id is chosen while the transaction holds the stream's
/// row lock, so one is enough; more are needed only by [`store::Store::append_in`](crate::store::Store::append_in)
/// on a connection outside a transaction, where the lock ends with its statement.
pub(super) const NEW_COMMIT_ID_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Retried {
    No,
    Yes,
}

/// Whether a retry waits for a stream's row lock that another transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LockWait {
    Wait,
    /// Waiting could deadlock: the transaction already holds the locks of other streams, taken in stream
    /// id order, and this stream may sort before them.
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lock {
    Held,
    /// Another transaction holds the row.
    Busy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Retry {
    /// Run the statement again as it is.
    Rerun,
    /// Run the statement again with a new crate-generated commit id, above the stream's last one.
    NewCommitId,
}

/// The reruns one append has used (see [`append::classify::decide`]). Each kind has its own budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Retries {
    /// After another append changed the stream while the statement ran: once.
    rerun: Retried,
    /// With a new crate-generated commit id: [`NEW_COMMIT_ID_ATTEMPTS`].
    new_commit_ids: u32,
}

impl Retries {
    pub(super) const NONE: Self = Self {
        rerun: Retried::No,
        new_commit_ids: 0,
    };

    /// Counts one more `retry`, or returns `false` when its budget is used up.
    fn take(&mut self, retry: Retry) -> bool {
        match retry {
            Retry::Rerun if self.rerun == Retried::No => {
                self.rerun = Retried::Yes;
                true
            }
            Retry::NewCommitId if self.new_commit_ids < NEW_COMMIT_ID_ATTEMPTS => {
                self.new_commit_ids += 1;
                true
            }
            Retry::Rerun | Retry::NewCommitId => false,
        }
    }
}

/// Counts one more run of the append, or returns the error to report when its retries are used up.
pub(super) fn take_retry(
    prepared: &mut prepare::Prepared,
    retry: Retry,
    actual: Option<i64>,
) -> Result<(), append::AppendError> {
    if prepared.retries.take(retry) {
        return Ok(());
    }

    Err(match retry {
        Retry::Rerun => prepared.conflict(actual),
        Retry::NewCommitId => prepared.out_of_order(),
    })
}

/// The one retry an append on a pooled connection gets on a new connection after losing the first, with
/// the same commit ids, so an attempt that committed is reported as deduplicated.
#[derive(Debug)]
pub(super) struct Reconnect {
    retried: Retried,
}

impl Reconnect {
    pub(super) fn new() -> Self {
        Self {
            retried: Retried::No,
        }
    }

    /// Whether to run the append again on a new connection after `error`; counts the retry if so.
    pub(super) fn after(&mut self, error: &append::AppendError) -> bool {
        let lost =
            matches!(error, append::AppendError::Database(error) if error.is_connection_loss());
        if !lost || self.retried == Retried::Yes {
            return false;
        }

        self.retried = Retried::Yes;
        true
    }
}

#[cfg(test)]
mod tests {
    use pges_core::version;
    use proptest::prelude::*;

    use super::*;
    use crate::{
        append::{
            AppendError,
            prepare::{CommitIdOrigin, prepared},
        },
        error,
    };

    /// A generated id gets a new one at most `NEW_COMMIT_ID_ATTEMPTS` times, and a rerun after a race is
    /// taken once; neither budget uses up the other.
    #[test]
    fn retries_are_bounded() {
        let mut p = prepared(version::ExpectedVersion::Any, CommitIdOrigin::Generated);

        take_retry(&mut p, Retry::Rerun, None).unwrap();
        for _ in 0..NEW_COMMIT_ID_ATTEMPTS {
            take_retry(&mut p, Retry::NewCommitId, Some(1)).unwrap();
        }

        assert!(matches!(
            take_retry(&mut p, Retry::NewCommitId, Some(1)),
            Err(AppendError::CommitIdOutOfOrder { .. })
        ));
        assert!(matches!(
            take_retry(&mut p, Retry::Rerun, Some(1)),
            Err(AppendError::Conflict { .. })
        ));
    }

    proptest! {
        /// In any order of requests, each kind is granted for a prefix of its own requests, up to its budget.
        #[test]
        fn budgets_are_independent_prefixes(requests in proptest::collection::vec(any::<bool>(), 0..20)) {
            let mut retries = Retries::NONE;
            let (mut reruns, mut new_ids) = (Vec::new(), Vec::new());
            for new_id in requests {
                if new_id {
                    new_ids.push(retries.take(Retry::NewCommitId));
                } else {
                    reruns.push(retries.take(Retry::Rerun));
                }
            }

            let granted = |taken: &[bool], budget: usize| {
                let expected: Vec<bool> = (0..taken.len()).map(|i| i < budget).collect();
                taken == expected.as_slice()
            };
            prop_assert!(granted(&reruns, 1));
            prop_assert!(granted(&new_ids, NEW_COMMIT_ID_ATTEMPTS as usize));
        }
    }

    #[test]
    fn a_lost_connection_is_retried_once() {
        let lost = || {
            AppendError::from(error::DbError::from(sqlx::Error::Io(
                std::io::Error::other("reset"),
            )))
        };
        let mut reconnect = Reconnect::new();

        assert!(!reconnect.after(&AppendError::NoEvents));
        assert!(!reconnect.after(&AppendError::from(error::DbError::from(
            sqlx::Error::RowNotFound
        ))));
        assert!(reconnect.after(&lost()));
        assert!(!reconnect.after(&lost()));
    }
}
