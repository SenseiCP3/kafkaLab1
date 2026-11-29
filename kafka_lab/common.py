"""Shared settings and message helpers used by the producer and consumer.

To experiment with a different message shape, change `build_message` here.
The Flink job in flink/jobs/ reads the same JSON fields, so update its
table schema too if you change them.
"""

import json
import os
from datetime import datetime, timezone

# From the host, the broker is exposed on localhost:29092 (see docker-compose.yml).
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "lab-messages")


def build_message(msg_id: int, text: str) -> dict:
    return {
        "id": msg_id,
        "text": text,
        "sent_at": datetime.now(timezone.utc).isoformat(),
    }


def encode(message: dict) -> bytes:
    return json.dumps(message).encode("utf-8")


def decode(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))
