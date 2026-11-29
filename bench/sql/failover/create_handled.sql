-- The rows the failover benchmark's handlers write: one per event an instance of the subscription handled.
-- No key, so a duplicate delivery shows as a second row.
CREATE TABLE IF NOT EXISTS public.bench_handled (
  position int8 NOT NULL,
  instance int2 NOT NULL
)
