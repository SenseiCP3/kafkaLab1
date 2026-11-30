"""Shared settings and message helpers used by the producer and consumer.

Each logical message is split into 1..MAX_CHUNKS partial messages (chunks).
All chunks of one logical message share the same `msg_id` (a UUID).

To experiment with a different message shape, change `build_chunks` here.
The Flink jobs in flink/jobs/ read the same JSON fields, so update their
table schemas too if you change them.
"""

import json
import os
import random
import uuid
from datetime import datetime, timezone

# From the host, the broker is exposed on localhost:29092 (see docker-compose.yml).
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "lab-messages")

MAX_CHUNKS = 5


def build_chunks(seq: int, max_chunks: int = MAX_CHUNKS) -> list[dict]:
    """Split one logical message into a random number of chunks (1..max_chunks).

    `seq` is the human-readable sequence number, shown in the text only.
    `msg_id` is a fresh UUID and identifies the logical message across its chunks.
    `partial_msg_idx` is 1-based and `partial_total` is the chunk count, so a
    consumer knows when it has the full message.
    """
    msg_id = str(uuid.uuid4())
    total = random.randint(1, max_chunks)
    return [
        {
            "msg_id": msg_id,
            "text": f"hello #{seq} chunk {idx} of {total}",
            "partial_msg_idx": idx,
            "partial_total": total,
            "sent_at": datetime.now(timezone.utc).isoformat(),
        }
        for idx in range(1, total + 1)
    ]


def encode(message: dict) -> bytes:
    return json.dumps(message).encode("utf-8")


def decode(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))
