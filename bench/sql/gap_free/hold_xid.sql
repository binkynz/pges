-- Takes a transaction id for the session's open transaction, as any writing transaction does, and returns it.
-- The long-transaction case keeps the transaction open afterwards: until it ends, the xmin of every snapshot
-- on the server stays at or below this id.
SELECT pg_current_xact_id()::text::int8 AS tx
