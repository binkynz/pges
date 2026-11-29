use super::{
    AppendError,
    prepare::{Prepared, conflict, out_of_order},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Retried {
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

/// How many times an append with a crate-generated commit id may run again with a new id because the
/// stream's last commit id was at or above it. The new id is chosen while the transaction holds the stream's
/// row lock, so one is enough; more are needed only by [`store::Store::append_in`] on a connection outside a
/// transaction, where the lock ends with its statement.
pub(super) const NEW_COMMIT_ID_ATTEMPTS: u32 = 5;

/// The reruns one append has used (see [`decide`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Retries {
    /// After another append changed the stream while the statement ran.
    pub(super) rerun: Retried,
    /// With a new crate-generated commit id.
    pub(super) new_commit_ids: u32,
}

impl Retries {
    pub(super) const NONE: Self = Self {
        rerun: Retried::No,
        new_commit_ids: 0,
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Retry {
    /// Run the statement again as it is.
    Rerun,
    /// Run the statement again with a new crate-generated commit id, above the stream's last one.
    NewCommitId,
}

/// Counts one more run of the append, or returns the error to report when its retries are used up.
pub(super) fn take_retry(
    prepared: &mut Prepared,
    retry: Retry,
    actual: Option<i64>,
) -> Result<(), AppendError> {
    match retry {
        Retry::Rerun if prepared.retries.rerun == Retried::No => {
            prepared.retries.rerun = Retried::Yes;
            Ok(())
        }
        Retry::Rerun => Err(conflict(prepared, actual)),
        Retry::NewCommitId if prepared.retries.new_commit_ids < NEW_COMMIT_ID_ATTEMPTS => {
            prepared.retries.new_commit_ids += 1;
            Ok(())
        }
        Retry::NewCommitId => Err(out_of_order(prepared)),
    }
}

#[cfg(test)]
mod tests {
    use pges_core::version;

    use super::*;
    use crate::append::prepare::{CommitIdOrigin, prepared};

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
}
