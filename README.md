# txn-event-pipeline

A small, runnable analytics pipeline for payment events: Kafka (Redpanda) into ClickHouse, a rollup maintained on insert, dbt models on top, and an Airflow DAG that schedules dbt.

All data is synthetic. This is a personal project built to show the patterns I use for streaming ingestion and ClickHouse modelling.

```
generator -> Kafka topic -> events_queue -> events_raw -> events (typed) -> daily_account_metrics
                                              (replayable)                        |
                                                                          dbt: stg_events, fct_daily_account_metrics
                                                                          Airflow + Cosmos schedules dbt
```

## Design decisions

- **Raw landing table.** Kafka lands in `events_raw` as the original JSON string. A materialized view parses it into `events`. If the parsing logic changes, the raw table can be replayed. Raw rows expire after 30 days.
- **Parse at write time.** JSON extraction runs once on insert, so queries read typed columns.
- **Duplicates.** Kafka delivery is at least once. `events` uses `ReplacingMergeTree` keyed on account, time and event id, so exact duplicates collapse on merge. Reads that need exact answers before a merge use `FINAL` (see `stg_events`).
- **Sort key.** `ORDER BY (account_id, event_time, event_id)` fits the main access pattern, per-account history. Dashboards across all accounts use the rollup instead.
- **Incremental rollup.** `daily_account_metrics` is an `AggregatingMergeTree` fed by a materialized view. Reads must `GROUP BY` and `sum()` again because parts merge in the background. Sums of `Decimal(18,2)` widen to `Decimal(38,2)`, and the column type reflects that (the tests caught this).
- **Checking queries.** `sql/queries/explain_example.sql` shows how I check primary key use with `EXPLAIN indexes = 1`.

## Run it

Needs Docker and Python 3.12.

```bash
pip install -r requirements.txt
make up           # Redpanda and ClickHouse, creates the events topic
make produce      # 100k synthetic events through Kafka
make report       # failure rate by day

# no Kafka? load a file straight into the raw table
make load-file
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q
```

The tests run the real DDL in an embedded ClickHouse (chdb) and check that raw JSON is parsed into the right typed values, that the rollup equals a direct aggregate, and that the report query returns valid failure rates. The generator tests check determinism and event shape. The Kafka tables are not covered because they need a broker.

## dbt and Airflow

```bash
cd dbt
cp profiles.yml.example ~/.dbt/profiles.yml
pip install dbt-clickhouse
dbt deps && dbt build
```

`dags/analytics_dbt.py` runs the dbt project in Airflow with astronomer-cosmos.

## Status

- Tested: generator, DDL, parsing, rollup and report query (`pytest`, 7 tests).
- Not yet tested end to end: the Docker stack, the Kafka tables, dbt and the Airflow DAG. They follow the documented behaviour of each tool, but run `make up` and `dbt build` before relying on them.

## Layout

```
generator/   synthetic event generator and CLI
sql/         ClickHouse DDL and example queries
dbt/         staging and mart models with tests
dags/        Airflow DAG using Cosmos
tests/       generator and SQL tests
```
