-- Incremental daily rollup, maintained on insert.
-- SimpleAggregateFunction(sum) lets merges add partial rows together, so reads
-- must GROUP BY and sum() again. sum() widens Decimal(18,2) to Decimal(38,2), so the column uses that type.
CREATE TABLE IF NOT EXISTS daily_account_metrics
(
    event_date       Date,
    account_id       UInt64,
    txn_count        SimpleAggregateFunction(sum, UInt64),
    completed_amount SimpleAggregateFunction(sum, Decimal(38, 2)),
    failed_count     SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, account_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS daily_account_metrics_mv TO daily_account_metrics AS
SELECT
    event_date,
    account_id,
    count()                                           AS txn_count,
    sumIf(amount, event_type = 'payment_completed')   AS completed_amount,
    countIf(event_type = 'payment_failed')            AS failed_count
FROM events
GROUP BY event_date, account_id;
