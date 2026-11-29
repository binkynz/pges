-- Makes logical decoding of failover slots wait until the standby's physical slot pges_standby has flushed
-- a commit, so a promoted standby never lacks a commit the sequencer saw. It applies after
-- server/reload.sql.
ALTER SYSTEM SET synchronized_standby_slots = 'pges_standby'
