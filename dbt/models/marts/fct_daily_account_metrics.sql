{{ config(engine='MergeTree()', order_by='(event_date, account_id)') }}

-- Reads the incrementally maintained rollup. The outer sum() is required because
-- AggregatingMergeTree may still hold unmerged partial rows.
with agg as (
    select
        event_date,
        account_id,
        sum(txn_count)        as txns,
        sum(completed_amount) as completed_amt,
        sum(failed_count)     as failed
    from {{ source('raw', 'daily_account_metrics') }}
    group by event_date, account_id
)

select
    event_date,
    account_id,
    txns          as txn_count,
    completed_amt as completed_amount,
    failed        as failed_count,
    round(failed / txns, 4) as failure_rate
from agg
