-- Raw landing table. Keeps the original payload so any parsing bug can be fixed and replayed.
CREATE TABLE IF NOT EXISTS events_raw
(
    payload     String,
    received_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY received_at
TTL received_at + INTERVAL 30 DAY;

-- Typed events. ReplacingMergeTree collapses exact duplicates (same key) during merges,
-- which makes at-least-once delivery from Kafka safe. Queries that need exact counts
-- before a merge happens should use FINAL or argMax patterns.
CREATE TABLE IF NOT EXISTS events
(
    event_id   UUID,
    event_time DateTime64(3),
    event_date Date,
    account_id UInt64,
    event_type LowCardinality(String),
    amount     Decimal(18, 2),
    currency   LowCardinality(String),
    props      String
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (account_id, event_time, event_id);

-- Parse once at write time so dashboards never pay for JSON extraction.
CREATE MATERIALIZED VIEW IF NOT EXISTS events_parse_mv TO events AS
SELECT
    toUUID(JSONExtractString(payload, 'event_id'))                  AS event_id,
    parseDateTime64BestEffort(JSONExtractString(payload, 'ts'), 3)  AS event_time,
    toDate(event_time)                                              AS event_date,
    JSONExtractUInt(payload, 'account_id')                          AS account_id,
    JSONExtractString(payload, 'type')                              AS event_type,
    JSONExtract(payload, 'amount', 'Decimal(18, 2)')                AS amount,
    JSONExtractString(payload, 'currency')                          AS currency,
    JSONExtractRaw(payload, 'props')                                AS props
FROM events_raw;
