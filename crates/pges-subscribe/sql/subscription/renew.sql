-- Renews a shard's lease, fenced, while the database supports this crate.
--
-- $1 the name, $2 the shard, $3 the fence, $4 the lease duration, $5 the crate's newest shared (pges) schema
-- version, $6 the store, $7 the crate's newest store schema version, $8 its newest outbox schema version.
-- Updates no row when the fence moved on (another instance took the shard over), or when the crate's version
-- for the shared scope, the store or the store's outbox scope (`<store>.outbox`) is outside the scope's
-- window, min_compatible to schema_version: above schema_version, the release's migrations have not run on
-- the scope; below min_compatible, a migration dropped support for the crate. The holder then reads
-- pges.scopes again and stops.
UPDATE {store}.subscriptions SET lease_until = now() + $4
WHERE name = $1 AND shard = $2 AND fence = $3
  AND NOT EXISTS (SELECT FROM pges.scopes
                  WHERE (scope = 'pges' AND $5 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope = $6 AND $7 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope = $6 || '.outbox' AND $8 NOT BETWEEN min_compatible AND schema_version))
