-- Check that a query uses the primary key before changing anything else.
-- Look at "Granules: x/y" under PrimaryKey. A small x/y means the filter is selective.
EXPLAIN indexes = 1
SELECT event_type, sum(amount)
FROM events
WHERE account_id = 42
  AND event_time >= now() - INTERVAL 7 DAY
GROUP BY event_type;
