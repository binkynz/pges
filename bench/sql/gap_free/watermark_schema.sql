-- Creates the watermark log of the gap-free benchmark: a plain events table with a sequence id and no
-- sequencer. Each row records the 64-bit id of the transaction that wrote it (`tx`, from pg_current_xact_id(),
-- the same for every row of a transaction). The log's order is (tx, id): transactions in the order their ids
-- were assigned, and a transaction's rows in id order. The primary key is the index readers scan in that
-- order.
CREATE TABLE bench_watermark_event (
  commit_id uuid NOT NULL,
  tx        int8 NOT NULL DEFAULT pg_current_xact_id()::text::int8,
  id        int8 GENERATED ALWAYS AS IDENTITY,
  payload   bytea NOT NULL,
  PRIMARY KEY (tx, id)
)
