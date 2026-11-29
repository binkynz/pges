-- Tries to take a store's maintenance lock until the transaction ends. True: taken.
--
-- $1 store name.
--
-- The same advisory key as maintain/lock.sql, which administration operations hold for their session, so a
-- store migration and maintenance never run at once: maintenance cannot add a leaf of the old shape while a
-- migration changes the store. Tried, not waited for in the server: the runner tries again until its lock
-- wait runs out, then names the holder (maintain/holder.sql).
SELECT pg_try_advisory_xact_lock(hashtext('pges.maintain.' || $1))
