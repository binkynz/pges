-- Lets logical decoding send commits without waiting for any standby. It applies after server/reload.sql.
ALTER SYSTEM SET synchronized_standby_slots = ''
