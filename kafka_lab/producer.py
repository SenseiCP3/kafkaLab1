"""Send a series of messages to the lab topic.

Usage (from the repo root):
    python -m kafka_lab.producer                # 10 messages, 1 second apart
    python -m kafka_lab.producer --count 50 --interval 0.2
"""

import argparse
import sys
import time

from confluent_kafka import Producer

from kafka_lab.common import BOOTSTRAP_SERVERS, TOPIC, build_chunks, encode


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[producer] delivery failed: {err}", file=sys.stderr)
    else:
        print(
            f"[producer] delivered key={msg.key().decode()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Basic Kafka producer")
    parser.add_argument("--count", type=int, default=10, help="number of messages to send")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between messages")
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    print(f"[producer] sending {args.count} message(s) to '{TOPIC}' at {BOOTSTRAP_SERVERS}")

    for i in range(1, args.count + 1):
        chunks = build_chunks(i)
        # Key every chunk by msg_id: chunks of one message land on the same partition,
        # in order, so a consumer can reassemble them.
        key = chunks[0]["msg_id"].encode("utf-8")
        for chunk in chunks:
            producer.produce(
                TOPIC,
                key=key,
                value=encode(chunk),
                on_delivery=delivery_report,
            )
            producer.poll(0)  # serve delivery callbacks
            time.sleep(args.interval)

    remaining = producer.flush(10)
    if remaining:
        print(f"[producer] {remaining} message(s) were not delivered", file=sys.stderr)
        sys.exit(1)
    print("[producer] done")


if __name__ == "__main__":
    main()
