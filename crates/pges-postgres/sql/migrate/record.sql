-- Records an applied migration, the SHA-256 of its text and the version of the crate that applied it.
--
-- $1 version, $2 scope, $3 name, $4 checksum, $5 crate version.
INSERT INTO pges.migrations (version, scope, name, checksum, crate_version) VALUES ($1, $2, $3, $4, $5)
