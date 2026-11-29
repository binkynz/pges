//! The database error shared by every operation's error enum.

use std::{error, fmt};

use sqlx::postgres::PgDatabaseError;

/// A database or connection error. Its message says only that, with the SQLSTATE when the server sent one;
/// the driver error, with the server's message, is its [`error::Error::source`], so a reporter that walks the
/// chain prints it once. The source is reachable without naming its type.
#[derive(Debug)]
pub struct DbError {
    source: sqlx::Error,
}

impl DbError {
    /// Whether running the operation again may succeed: a serialization failure or a deadlock (40001,
    /// 40P01), which rolled the operation back, or an error for which [`DbError::outcome_unknown`] is true.
    pub fn is_retryable(&self) -> bool {
        if self.outcome_unknown() {
            return true;
        }

        matches!(
            sqlstate(&self.source).as_deref(),
            Some(SERIALIZATION_FAILURE | DEADLOCK_DETECTED)
        )
    }

    /// Whether the operation may have taken effect although it failed: the connection ended while it ran.
    /// It was lost, or the server closed it with a FATAL error: a shutdown or termination (57P01, 57P02,
    /// 57P03), a session or transaction timeout (`idle_session_timeout` 57P05,
    /// `idle_in_transaction_session_timeout` 25P03, `transaction_timeout` 25P04) or a connection exception
    /// (class 08).
    ///
    /// [`crate::store::Store::append`] and [`crate::store::Store::append_many`] retry once after such an
    /// error, with the same commit ids. To retry an append yourself, give it a commit id with
    /// [`crate::append::Append::commit_id`] up front and reuse it: an append whose first attempt committed
    /// then returns its result as [`crate::append::Outcome::Deduplicated`] instead of appending again. A
    /// batch takes no commit ids, so read its streams before running it again.
    pub fn outcome_unknown(&self) -> bool {
        is_connection_loss(&self.source)
    }

    /// The SQLSTATE code the server reported, if the error came from the server.
    pub fn code(&self) -> Option<&str> {
        self.source
            .as_database_error()?
            .try_downcast_ref::<PgDatabaseError>()
            .map(PgDatabaseError::code)
    }

    pub(crate) fn is_connection_loss(&self) -> bool {
        is_connection_loss(&self.source)
    }

    /// The partitioned table of `schema` that found no partition for a row, if that is the error: PostgreSQL
    /// reports it as a check violation (23514) that names the table and no constraint.
    pub(crate) fn unrouted_table(&self, schema: &str) -> Option<&str> {
        let error = self
            .source
            .as_database_error()?
            .try_downcast_ref::<PgDatabaseError>()?;

        (error.code() == CHECK_VIOLATION
            && error.constraint().is_none()
            && error.schema() == Some(schema))
        .then(|| error.table())
        .flatten()
    }

    /// The value of the one-column partition key `column` that no partition took, from the detail of the
    /// routing error: `Partition key of the failing row contains (category_id) = (3).` The sentence is
    /// translated with `lc_messages` and the key text is not, so only `(<column>) = (<value>)` is read.
    /// PostgreSQL leaves the detail out when the role may not read the key column or the table has row-level
    /// security.
    pub(crate) fn unrouted_key(&self, column: &str) -> Option<&str> {
        let detail = self
            .source
            .as_database_error()?
            .try_downcast_ref::<PgDatabaseError>()?
            .detail()?;
        let marker = format!("({column}) = (");
        let start = detail.find(&marker)? + marker.len();
        let value = &detail[start..];

        value.find(')').map(|end| &value[..end])
    }
}

/// SQLSTATE 23514: a row fails a CHECK constraint, or no partition takes it.
const CHECK_VIOLATION: &str = "23514";

/// SQLSTATE 40001: a serializable transaction conflicted with another and was rolled back.
const SERIALIZATION_FAILURE: &str = "40001";

/// SQLSTATE 40P01: the server broke a deadlock by rolling this transaction back.
pub(crate) const DEADLOCK_DETECTED: &str = "40P01";

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match sqlstate(&self.source) {
            Some(code) => write!(f, "database error (SQLSTATE {code})"),
            None => f.write_str("database error"),
        }
    }
}

impl error::Error for DbError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&self.source)
    }
}

impl From<sqlx::Error> for DbError {
    fn from(source: sqlx::Error) -> Self {
        Self { source }
    }
}

/// Turns a driver result into one whose error converts, with `?`, into an operation's error enum. For the
/// pges crates; not part of the public API.
#[doc(hidden)]
pub trait DbResult<T> {
    /// The result with its error wrapped in a [`DbError`].
    fn db(self) -> Result<T, DbError>;
}

impl<T> DbResult<T> for Result<T, sqlx::Error> {
    fn db(self) -> Result<T, DbError> {
        self.map_err(DbError::from)
    }
}

pub(crate) fn sqlstate(error: &sqlx::Error) -> Option<String> {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .map(|code| code.into_owned())
}

/// Whether the connection ended under the statement. The driver reports a FATAL error the server sends
/// before closing the connection as a database error, so those SQLSTATEs count too.
pub(crate) fn is_connection_loss(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::WorkerCrashed => true,
        _ => sqlstate(error).is_some_and(|code| ends_the_session(&code)),
    }
}

/// Whether the server reports `code` with a FATAL error that closes the connection.
fn ends_the_session(code: &str) -> bool {
    SESSION_ENDING.contains(&code) || code.starts_with(CONNECTION_EXCEPTION_CLASS)
}

/// The SQLSTATEs other than class 08 with which the server ends a session: a shutdown or termination
/// (57P01 `admin_shutdown`, 57P02 `crash_shutdown`, 57P03 `cannot_connect_now`), or a timeout of the session
/// (57P05 `idle_session_timeout`) or of its transaction (25P03 `idle_in_transaction_session_timeout`, 25P04
/// `transaction_timeout`). The connection is gone after each, so the operation can only be retried on a new
/// one, as after a lost connection.
const SESSION_ENDING: [&str; 6] = ["57P01", "57P02", "57P03", "57P05", "25P03", "25P04"];

/// SQLSTATE class 08, connection exception.
const CONNECTION_EXCEPTION_CLASS: &str = "08";

/// The name of the constraint a database error names, if any.
pub(crate) fn constraint(error: &sqlx::Error) -> Option<&str> {
    error.as_database_error().and_then(|e| e.constraint())
}

/// The detail of a server error, such as the key a unique violation names, if it has one. PostgreSQL leaves
/// the key out when the role may not read its columns.
pub(crate) fn detail(error: &sqlx::Error) -> Option<&str> {
    error
        .as_database_error()?
        .try_downcast_ref::<PgDatabaseError>()?
        .detail()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fatal_session_ends_are_connection_losses() {
        for code in [
            "57P01", "57P02", "57P03", "57P05", "25P03", "25P04", "08006", "08P01",
        ] {
            assert!(ends_the_session(code), "{code}");
        }
        for code in ["57P04", "57014", "25P02", "40001", "23505", "55P03"] {
            assert!(!ends_the_session(code), "{code}");
        }
    }
}
