"""PyFlink job: reassemble chunked messages and print each one once it is complete.

Reads the same lab topic as kafka_to_print.py, but in its own consumer group, so
both jobs see every record. Chunks are grouped by `msg_id`. A message is emitted
only when every chunk 1..partial_total has arrived, and it is emitted exactly once.
Incomplete messages print nothing.

Output goes to the TaskManager log:
    docker compose logs -f taskmanager

Submit it from the host (after `docker compose up -d`):
    docker compose exec jobmanager /opt/flink/bin/flink run -d \
        -py /opt/jobs/aggregate_chunks.py

Notes:
- Each msg_id keeps state in Flink until the job is cancelled. Fine for a lab;
  a real job would set a state TTL (table.exec.state.ttl) or use windows.
- Chunks are appended to the list in arrival order. Because the producer keys
  every chunk by msg_id, one message's chunks stay in order on one partition.
"""

from pyflink.table import EnvironmentSettings, TableEnvironment

# Inside the docker network the broker is reachable as kafka:9092.
BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC = "lab-messages"


def main() -> None:
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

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
            'properties.group.id' = 'flink-aggregate-chunks',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    t_env.execute_sql("""
        CREATE TABLE completed_messages (
            msg_id STRING,
            total_chunks INT,
            chunks STRING
        ) WITH (
            'connector' = 'print'
        )
    """)

    # The HAVING clause filters out a group until its distinct chunk count reaches
    # partial_total. Once it passes, no further chunks arrive for that msg_id, so
    # the row is emitted once, with all of its chunks.
    t_env.execute_sql("""
        INSERT INTO completed_messages
        SELECT
            msg_id,
            MAX(partial_total),
            LISTAGG(`text`, ' | ')
        FROM lab_messages
        GROUP BY msg_id
        HAVING COUNT(DISTINCT partial_msg_idx) = MAX(partial_total)
    """)


if __name__ == "__main__":
    main()
