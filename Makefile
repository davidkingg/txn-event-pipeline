CH = http://localhost:8123

up:
	docker compose up -d
	until docker compose exec -T redpanda rpk cluster info >/dev/null 2>&1; do sleep 2; done
	docker compose exec -T redpanda rpk topic create events || true

down:
	docker compose down -v

produce:            ## stream 100k events through Kafka
	python -m generator.cli --count 100000 --bootstrap localhost:19092 --topic events

load-file:          ## no Kafka: generate a file and load it into the raw table
	python -m generator.cli --count 100000 --out data/events.jsonl
	curl -s '$(CH)/?query=INSERT%20INTO%20events_raw%20(payload)%20FORMAT%20LineAsString' --data-binary @data/events.jsonl

report:
	curl -s '$(CH)/' --data-binary @sql/queries/failure_rate_by_day.sql

test:
	pytest -q
