-- Makes every standby asynchronous: commits wait for none. It applies after server/reload.sql.
ALTER SYSTEM SET synchronous_standby_names = ''
