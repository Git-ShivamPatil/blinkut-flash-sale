-- Storage settings for tables that change constantly (see the inventory
-- migration of the same name for the reasoning).
ALTER TABLE orders SET (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.05);
ALTER TABLE idempotency_keys SET (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.05);
ALTER TABLE outbox SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
