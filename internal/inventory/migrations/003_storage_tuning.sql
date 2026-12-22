-- Storage settings for tables that change constantly.
--
-- stock: a few thousand rows updated thousands of times a second during a
-- sale. Half-empty pages (fillfactor 50) let Postgres keep each new row
-- version on the same page (a HOT update), so indexes are not touched and
-- the table does not bloat; vacuum runs after a fixed number of changes
-- instead of a percentage of a tiny table.
ALTER TABLE stock SET (fillfactor = 50,
                       autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 2000,
                       autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 2000);

-- reservations: every row changes status once or twice after insert.
ALTER TABLE reservations SET (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.05);

-- outbox: insert, mark published, delete a day later: vacuum often.
ALTER TABLE outbox SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
