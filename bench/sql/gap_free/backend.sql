-- The session's backend process id and database, so the gap-free benchmark can find the server's processes
-- in /proc when the server runs on the same machine.
SELECT pg_backend_pid() AS pid, current_database() AS database
