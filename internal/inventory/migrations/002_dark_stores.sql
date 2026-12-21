-- 500 dark stores spread over Bengaluru (deterministic coordinates), so
-- "fulfil from the nearest store with stock" works on the live link.
-- Stores created later by the evaluation hook have no coordinates and are
-- simply not candidates for nearest-store fulfilment.
INSERT INTO stores (store_id, name, lat, lng)
SELECT 'store-' || lpad(i::text, 3, '0'),
       'Blinkut dark store ' || i,
       12.85 + ((hashtext('lat' || i) & 2147483647) % 10000) / 40000.0,  -- 12.85 .. 13.10
       77.45 + ((hashtext('lng' || i) & 2147483647) % 10000) / 33333.0   -- 77.45 .. 77.75
  FROM generate_series(1, 500) AS i
ON CONFLICT (store_id) DO UPDATE SET lat = EXCLUDED.lat, lng = EXCLUDED.lng
WHERE stores.lat IS NULL;
