//! The SQLSTATE codes subscriptions and backfills react to.

/// `unique_violation`: another instance created the same row first.
pub(crate) const UNIQUE_VIOLATION: &str = "23505";

/// `in_failed_sql_transaction`: a statement ran in a transaction an earlier error aborted.
pub(crate) const IN_FAILED_SQL_TRANSACTION: &str = "25P02";

/// `serialization_failure`: the transaction lost a race with a concurrent one and can be retried.
pub(crate) const SERIALIZATION_FAILURE: &str = "40001";

/// Class 22, data exception: the same statement fails the same way on every attempt.
const DATA_EXCEPTION_CLASS: &str = "22";

/// Class 23, integrity constraint violation: the same statement fails the same way on every attempt.
const INTEGRITY_CONSTRAINT_VIOLATION_CLASS: &str = "23";

/// Whether the server answered with the SQLSTATE `code`.
pub(crate) fn is(error: &sqlx::Error, code: &str) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|reported| reported == code)
}

/// Whether a COMMIT that failed with `code` would fail again on every retry of the same writes: an
/// integrity constraint violation (such as a deferred unique constraint) or a data exception (such as a
/// deferred trigger's cast).
pub(crate) fn never_commits(code: &str) -> bool {
    code.starts_with(INTEGRITY_CONSTRAINT_VIOLATION_CLASS) || code.starts_with(DATA_EXCEPTION_CLASS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constraint_violations_and_data_exceptions_never_commit() {
        assert!(never_commits(UNIQUE_VIOLATION));
        assert!(never_commits("23503"));
        assert!(never_commits("22P02"));
        assert!(!never_commits(SERIALIZATION_FAILURE));
        assert!(!never_commits(IN_FAILED_SQL_TRANSACTION));
        assert!(!never_commits("55P03"));
        assert!(!never_commits("25006"));
    }

    #[test]
    fn only_server_errors_carry_a_code() {
        assert!(!is(&sqlx::Error::PoolTimedOut, SERIALIZATION_FAILURE));
    }
}
