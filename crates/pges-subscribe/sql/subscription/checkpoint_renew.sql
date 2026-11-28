-- Moves a shard's cursor and renews its lease, fenced, while the database supports this crate.
--
-- $1 the name, $2 the shard, $3 the new cursor, $4 the fence, $5 the lease duration, $6 the crate's newest
-- shared (pges) schema version, $7 the store, $8 the crate's newest store schema version, $9 its newest
-- outbox schema version, $10 the cursor the instance holds. Updates no row when the fence moved on (another
-- instance took the shard over), when the stored cursor is elsewhere (as subscription/checkpoint.sql), or
-- when the crate's version for the shared scope, the store or the store's outbox scope is outside the
-- scope's window, as subscription/renew.sql.
UPDATE {store}.subscriptions SET position = $3, lease_until = now() + $5
WHERE name = $1 AND shard = $2 AND fence = $4 AND position = $10
  AND NOT EXISTS (SELECT FROM pges.scopes
                  WHERE (scope = 'pges' AND $6 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope = $7 AND $8 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope = $7 || '.outbox' AND $9 NOT BETWEEN min_compatible AND schema_version))
