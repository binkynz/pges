-- Caps every transaction in the scratch database at the store's default max_txn_age, which
-- Admin::apply_retention requires of the writer roles; a database setting counts for every role.
ALTER DATABASE {database} SET transaction_timeout = '1h'
