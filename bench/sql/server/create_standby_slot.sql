-- Creates the physical slot pges_standby the standby streams through, reserving WAL from now on, so the
-- standby's base backup and streaming need no WAL the primary has removed.
SELECT slot_name FROM pg_create_physical_replication_slot('pges_standby', true)
