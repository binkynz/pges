-- The isolation level of the caller's transaction, which delete_stream in a unit of work requires to be
-- READ COMMITTED: see delete/begin.sql.
SELECT current_setting('transaction_isolation') AS isolation
