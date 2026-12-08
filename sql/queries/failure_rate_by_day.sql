-- Reads the rollup. Note the outer sum(): partial rows may not be merged yet.
SELECT
    event_date,
    sum(txn_count)                                   AS txns,
    sum(failed_count)                                AS failed,
    round(sum(failed_count) / sum(txn_count), 4)     AS failure_rate
FROM daily_account_metrics
GROUP BY event_date
ORDER BY event_date;
