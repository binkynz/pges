-- The standby streaming through the physical slot pges_standby, as the primary sees it: its
-- application_name, address (NULL over a Unix socket), state and synchronous state. No row while it is not
-- connected.
SELECT r.application_name, r.client_addr::text AS client_addr, r.state, r.sync_state
FROM pg_stat_replication r
JOIN pg_replication_slots s ON s.active_pid = r.pid
WHERE s.slot_name = 'pges_standby' AND s.slot_type = 'physical'
