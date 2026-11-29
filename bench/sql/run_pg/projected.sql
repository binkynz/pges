-- The events the read model has applied, over every stream.
SELECT coalesce(sum(events), 0)::int8 AS events FROM bench_projection
