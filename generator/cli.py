"""Write events to a JSONL file, or publish them to Kafka.

  python -m generator.cli --count 100000 --out data/events.jsonl
  python -m generator.cli --count 100000 --bootstrap localhost:19092 --topic events
"""
import argparse
import sys
from pathlib import Path

from generator.events import stream, to_json


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--count", type=int, default=10_000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--accounts", type=int, default=1000)
    p.add_argument("--out", help="write JSON lines to this file")
    p.add_argument("--bootstrap", help="Kafka bootstrap servers, e.g. localhost:19092")
    p.add_argument("--topic", default="events")
    args = p.parse_args(argv)

    if not args.out and not args.bootstrap:
        p.error("give --out or --bootstrap")

    events = stream(args.count, seed=args.seed, n_accounts=args.accounts)

    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        with open(args.out, "w") as f:
            for e in events:
                f.write(to_json(e) + "\n")
        print(f"wrote {args.count} events to {args.out}")
    else:
        from kafka import KafkaProducer  # imported here so file mode needs no Kafka client

        producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=50,
                                 value_serializer=lambda v: v.encode())
        for e in events:
            producer.send(args.topic, to_json(e))
        producer.flush()
        print(f"published {args.count} events to {args.topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
