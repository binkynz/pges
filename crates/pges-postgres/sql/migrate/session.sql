-- Sets up a migration's transaction: DDL fails after waiting one second for a lock, so the runner rolls the
-- migration back and retries it instead of queueing appends, renewals and reads behind it for as long as the
-- longest reader runs. Timestamps without an offset are read in UTC.
--
-- Two statements, sent with the simple query protocol. SET LOCAL: the settings end with the transaction.
SET LOCAL lock_timeout = '1s'; SET LOCAL TimeZone = 'UTC'
