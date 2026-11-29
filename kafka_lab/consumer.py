"""Read messages from the lab topic and print them. Press Ctrl+C to stop.

Usage (from the repo root):
    python -m kafka_lab.consumer                       # new group, read from the beginning
    python -m kafka_lab.consumer --group my-group      # reuse a group to see offset resume
    python -m kafka_lab.consumer --offset-reset latest # only messages sent after start
"""

import argparse

from confluent_kafka import Consumer, KafkaError, KafkaException

from kafka_lab.common import BOOTSTRAP_SERVERS, TOPIC, decode


def main() -> None:
    parser = argparse.ArgumentParser(description="Basic Kafka consumer")
    parser.add_argument("--group", default="lab-consumer", help="consumer group id")
    parser.add_argument(
        "--offset-reset",
        choices=["earliest", "latest"],
        default="earliest",
        help="where to start when the group has no committed offset",
    )
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": args.group,
            "auto.offset.reset": args.offset_reset,
        }
    )
    consumer.subscribe([TOPIC])
    print(f"[consumer] group='{args.group}' subscribed to '{TOPIC}' at {BOOTSTRAP_SERVERS}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            value = decode(msg.value())
            print(
                f"[consumer] partition={msg.partition()} offset={msg.offset()} "
                f"key={msg.key().decode() if msg.key() else None} value={value}"
            )
    except KeyboardInterrupt:
        print("\n[consumer] stopping")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
