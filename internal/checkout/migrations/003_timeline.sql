-- The order timeline (GET /api/orders/{id}/timeline) reads one order's
-- events and webhooks. These indexes make that a few index lookups instead
-- of scans of tables that hold a day of events and a month of webhooks.
CREATE INDEX outbox_aggregate ON outbox ((envelope->>'aggregate_id'));
CREATE INDEX payment_events_order ON payment_events (order_id);
