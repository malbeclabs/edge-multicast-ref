-- `reduce_flags` on marketbyorder.events, for a volume created before the
-- column.
--
-- The book-builder writes it on every order_reduce row (market-by-order 3.6.0),
-- so run this before deploying a book-builder that writes the column. Every
-- row written before it carries no reduction, and the default 0 reads right
-- with no backfill.
ALTER TABLE marketbyorder.events ADD COLUMN IF NOT EXISTS reduce_flags UInt8 DEFAULT 0 AFTER exec_flags;
