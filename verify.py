"""Quick Kafka verification consumer for debugging topics locally."""

import argparse
import json
import sys

from confluent_kafka import Consumer, KafkaException, TopicPartition


def read_last_messages(
    bootstrap_servers: str,
    topic: str,
    limit: int,
    follow: bool,
) -> None:
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"verify-cli-{topic}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    try:
        metadata = consumer.list_topics(topic=topic, timeout=5.0)
        if topic not in metadata.topics:
            print(f"Topic '{topic}' not found.", file=sys.stderr)
            sys.exit(1)

        partitions = [
            TopicPartition(topic, p) for p in metadata.topics[topic].partitions
        ]
        if not follow:
            assigned = []
            for tp in partitions:
                low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                start = max(low, high - limit)
                assigned.append(TopicPartition(topic, tp.partition, start))
            consumer.assign(assigned)
        else:
            consumer.subscribe([topic])

        printed = 0
        empty_polls = 0
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                empty_polls += 1
                if not follow and empty_polls >= 2:
                    break
                continue
            empty_polls = 0
            if msg.error():
                raise KafkaException(msg.error())

            key = msg.key().decode("utf-8") if msg.key() else None
            raw = msg.value().decode("utf-8") if msg.value() else ""
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = raw

            print(
                json.dumps(
                    {
                        "topic": msg.topic(),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "key": key,
                        "value": payload,
                    },
                    indent=2,
                )
            )
            printed += 1
            if not follow and printed >= limit:
                break
    finally:
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect last Kafka messages.")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument(
        "--topic",
        default="traces",
        choices=["traces", "metriques", "fault_events", "alertes_obs", "traces_dlq"],
    )
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args()
    read_last_messages(args.bootstrap, args.topic, args.limit, args.follow)


if __name__ == "__main__":
    main()
