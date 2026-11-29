-- Records that an instance handled a batch's events.
--
-- $1 the events' positions (int8[]), $2 the instance (int2). One statement per batch, so a `run_pg`
-- handler adds one round trip to its transaction.
INSERT INTO public.bench_handled (position, instance) SELECT unnest($1::int8[]), $2::int2
