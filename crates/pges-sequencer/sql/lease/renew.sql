-- Extends the lease held under a fence, while the database supports this crate.
--
-- $1 how long the lease lasts from now
-- $2 the holder's fence
-- $3 the crate's newest shared (pges) schema version
-- $4 the crate's newest store schema version
-- $5 the crate's newest outbox schema version
--
-- Zero rows: another process bumped the fence and took the lease over, or the crate's version for the shared
-- scope, some store or some store's outbox scope (`<store>.outbox`) is outside the scope's window,
-- min_compatible to schema_version (the sequencer writes to every store). Above schema_version: the release's
-- migrations have not run on the scope; below min_compatible: a migration dropped support for the crate. The
-- holder stands down, or stops when pges.scopes says which.
UPDATE pges.sequencer SET lease_until = now() + $1
WHERE fence = $2
  AND NOT EXISTS (SELECT FROM pges.scopes
                  WHERE (scope = 'pges' AND $3 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope IN (SELECT schema_name FROM pges.stores)
                         AND $4 NOT BETWEEN min_compatible AND schema_version)
                     OR (scope IN (SELECT schema_name || '.outbox' FROM pges.stores)
                         AND $5 NOT BETWEEN min_compatible AND schema_version))
