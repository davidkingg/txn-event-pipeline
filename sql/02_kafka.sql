-- Kafka consumer. Needs a reachable broker, so it is kept out of the unit tests.
CREATE TABLE IF NOT EXISTS events_queue (payload String)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'events',
         kafka_group_name = 'clickhouse_events',
         kafka_format = 'JSONAsString',
         kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS events_queue_mv TO events_raw AS
SELECT payload FROM events_queue;
