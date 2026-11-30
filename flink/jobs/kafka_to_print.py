"""Minimal PyFlink job: read the lab topic from Kafka and print each chunk as it arrives.

Output goes to the TaskManager log (the `print` sink), not to your terminal:
    docker compose logs -f taskmanager

Submit it from the host (after `docker compose up -d`):
    docker compose exec jobmanager /opt/flink/bin/flink run -d \
        -py /opt/jobs/kafka_to_print.py
"""

from pyflink.table import EnvironmentSettings, TableEnvironment

# Inside the docker network the broker is reachable as kafka:9092.
BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "lab-messages"


def main() -> None:
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

    # Must match the JSON produced by kafka_lab/common.py::build_chunks.
    t_env.execute_sql(f"""
        CREATE TABLE lab_messages (
            msg_id STRING,
            `text` STRING,
            partial_msg_idx INT,
            partial_total INT,
            sent_at STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC}',
            'properties.bootstrap.servers' = '{BOOTSTRAP_SERVERS}',
            'properties.group.id' = 'flink-kafka-to-print',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    t_env.execute_sql("""
        CREATE TABLE printed_chunks (
            msg_id STRING,
            `text` STRING,
            partial_msg_idx INT,
            partial_total INT,
            sent_at STRING
        ) WITH (
            'connector' = 'print'
        )
    """)

    # Continuous query: runs until cancelled. execute_sql returns once the job is submitted.
    t_env.execute_sql("""
        INSERT INTO printed_chunks
        SELECT msg_id, UPPER(`text`), partial_msg_idx, partial_total, sent_at FROM lab_messages
    """)


if __name__ == "__main__":
    main()
