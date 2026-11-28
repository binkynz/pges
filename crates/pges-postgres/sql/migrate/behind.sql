-- Finds a scope whose schema is older than this crate needs: its schema_version is below the crate's newest
-- migration for it, because the release's migrations have not run on it yet. A running process reads it
-- after a lease renewal or acquire was refused, as migrate/too_old.sql.
--
-- $1 the crate's newest shared (pges) schema version, $2 its newest store schema version, $3 the store to
-- check, or NULL for every store, $4 its newest outbox schema version. Returns the shared scope first, then
-- stores by name, each store's outbox scope right after the store, as migrate/too_old.sql; no row when no
-- checked scope is behind.
SELECT scope, schema_version FROM pges.scopes
WHERE CASE WHEN scope = 'pges' THEN schema_version < $1
           WHEN scope LIKE '%.outbox'
             THEN coalesce(scope = $3 || '.outbox', scope IN (SELECT schema_name || '.outbox' FROM pges.stores))
                  AND schema_version < $4
           ELSE coalesce(scope = $3, scope IN (SELECT schema_name FROM pges.stores)) AND schema_version < $2 END
ORDER BY scope <> 'pges', scope COLLATE "C"
LIMIT 1
