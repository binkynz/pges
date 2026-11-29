-- Begins delete_stream's own transaction at READ COMMITTED, whatever default_transaction_isolation says.
--
-- delete/snapshot.sql must see a snapshot that a save committed while the deletion waited for the stream's
-- row lock. The save only locks that row (FOR KEY SHARE), so at REPEATABLE READ the deletion would neither
-- see the new snapshot nor fail with a serialization error, and the snapshot would outlive the stream.
BEGIN ISOLATION LEVEL READ COMMITTED
