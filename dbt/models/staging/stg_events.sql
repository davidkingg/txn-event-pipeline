-- One row per event. FINAL collapses duplicates that ReplacingMergeTree has not merged yet.
select
    event_id,
    event_time,
    event_date,
    account_id,
    event_type,
    amount,
    currency,
    JSONExtractString(props, 'channel')           as channel,
    JSONExtractString(props, 'merchant_category') as merchant_category
from {{ source('raw', 'events') }} final
