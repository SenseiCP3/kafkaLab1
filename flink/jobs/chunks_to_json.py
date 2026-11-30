"""PyFlink DataStream job: reassemble chunked messages and print each one as JSON.

Same input as aggregate_chunks.py, but built with StreamExecutionEnvironment and
keyed state instead of SQL. Chunks are keyed by msg_id. When every chunk
1..partial_total has arrived, the job emits one JSON document and never emits
that msg_id again. Incomplete messages print nothing.

Output goes to the TaskManager log:
    docker compose logs -f taskmanager

Submit it from the host (after `docker compose up -d`):
    docker compose exec jobmanager /opt/flink/bin/flink run -d \
        -py /opt/jobs/chunks_to_json.py

Notes:
- Per-msg_id state (MapState of chunks + a "done" flag) is kept until the job is
  cancelled. Fine for a lab; a real job would set a state TTL.
- Malformed JSON is dropped by a filter, similar to json.ignore-parse-errors.
"""

import json

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor

# Inside the docker network the broker is reachable as kafka:9092.
BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "lab-messages"
GROUP_ID = "flink-chunks-to-json"
# The venv created in flink/Dockerfile.
PYTHON_EXECUTABLE = "/opt/pyflink-venv/bin/python"


def parse(raw: str) -> dict | None:
    """Return the decoded record, or None if the value is not valid JSON."""
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def to_json(msg_id: str, total: int, chunks: list[dict]) -> str:
    """Render one complete message. Chunks are already sorted by partial_msg_idx."""
    doc = {
        "msg_id": msg_id,
        "total_chunks": total,
        "chunks": [
            {
                "idx": chunk["partial_msg_idx"],
                "sent_at": chunk["sent_at"],
                "text": chunk["text"],
            }
            for chunk in chunks
        ],
    }
    return json.dumps(doc, indent=2)


class AssembleMessage(KeyedProcessFunction):
    """Buffers chunks for one msg_id and emits the JSON once all of them have arrived."""

    def open(self, runtime_context):
        # partial_msg_idx -> raw JSON of that chunk
        self.chunks = runtime_context.get_map_state(
            MapStateDescriptor("chunks", Types.INT(), Types.STRING())
        )
        # Set once the message has been emitted, so a redelivered chunk can't re-emit it.
        self.emitted = runtime_context.get_state(
            ValueStateDescriptor("emitted", Types.BOOLEAN())
        )

    def process_element(self, raw, ctx):
        if self.emitted.value():
            return

        record = parse(raw)
        self.chunks.put(record["partial_msg_idx"], raw)

        total = record["partial_total"]
        if not all(self.chunks.contains(i) for i in range(1, total + 1)):
            return  # still waiting for chunks

        ordered = [parse(self.chunks.get(i)) for i in range(1, total + 1)]
        self.emitted.update(True)
        self.chunks.clear()
        yield to_json(record["msg_id"], total, ordered)


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    # The TaskManager runs Python functions (lambdas, KeyedProcessFunction) with this
    # interpreter. The default is `python`, which is not on PATH in the image.
    env.set_python_executable(PYTHON_EXECUTABLE)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    messages = env.from_source(source, WatermarkStrategy.no_watermarks(), "lab-messages")

    (
        messages
        .filter(lambda raw: parse(raw) is not None)
        .key_by(lambda raw: parse(raw)["msg_id"], key_type=Types.STRING())
        .process(AssembleMessage(), output_type=Types.STRING())
        .print()
    )

    # Unbounded source: runs until the job is cancelled.
    env.execute("chunks-to-json")


if __name__ == "__main__":
    main()
