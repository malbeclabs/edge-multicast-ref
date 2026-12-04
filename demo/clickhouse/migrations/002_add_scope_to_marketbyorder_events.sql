-- `scope` on marketbyorder.events, for a volume created before the column.
--
-- The book-builder writes `channel` or `instrument` on every row, so run this
-- before deploying a book-builder that writes the column. The default is an
-- expression on the row, which ClickHouse evaluates for parts written before
-- the ADD COLUMN: every row written before a publisher could publish
-- instrument 0 holds 0 only when it names no instrument, so old rows read
-- right with no backfill. A plain DEFAULT 'instrument' would label every old
-- channel-scoped row as instrument 0's.
ALTER TABLE marketbyorder.events ADD COLUMN IF NOT EXISTS scope LowCardinality(String) DEFAULT if(instrument_id = 0, 'channel', 'instrument') AFTER symbol;
