# kafkaLab1

test repo for kafka, flink

A small playground for sending messages through Kafka with a Python producer/consumer and watching a Flink (PyFlink) job consume them.

## What's in here

| Path | Purpose |
| --- | --- |
| `docker-compose.yml` | Kafka broker (KRaft, no ZooKeeper), topic init, Flink JobManager + TaskManager |
| `flink/Dockerfile` | Flink 2.3 image with PyFlink and the Kafka SQL connector |
| `flink/jobs/kafka_to_print.py` | PyFlink job: reads `lab-messages` and prints each chunk as it arrives |
| `flink/jobs/aggregate_chunks.py` | PyFlink job: reassembles chunks by `msg_id` and prints each message once it is complete |
| `kafka_lab/common.py` | Broker/topic settings and the message shape (**edit `build_chunks` to change your message**) |
| `kafka_lab/producer.py` | Basic producer (`confluent-kafka`) |
| `kafka_lab/consumer.py` | Basic consumer (`confluent-kafka`) |
| `requirements.txt` | Python deps (`confluent-kafka`) |

Ports used on your machine:

- `29092` — Kafka (for the Python producer/consumer)
- `8081` — Flink web UI

## Prerequisites

- Docker with Compose v2 (`docker compose version`)
- Python 3.15 for the producer/consumer. Easiest route is [uv](https://docs.astral.sh/uv/), which can fetch 3.15 for you.

## One-time setup

Run from the repo root.

**macOS / Linux**

```bash
pip install uv                          # or: brew install uv / curl -LsSf https://astral.sh/uv/install.sh | sh
uv venv --python 3.15 .venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

**Windows (PowerShell)**

```powershell
pip install uv
uv venv --python 3.15 .venv
.venv\Scripts\Activate.ps1
uv pip install -r requirements.txt
```

If you already have Python 3.15 installed, you can skip `uv` and use `python3.15 -m venv .venv` followed by `pip install -r requirements.txt`.

> The Flink container uses its own Python 3.12 (PyFlink 2.3 doesn't support 3.15 yet). You don't need to install anything extra for that; it's baked into the image.

## Running it: which terminal does what

You'll use up to four terminals. Activate the venv (`source .venv/bin/activate` or `.venv\Scripts\Activate.ps1`) in any terminal that runs Python.

| Terminal | Purpose | Command |
| --- | --- | --- |
| **1. Stack** | Start Kafka + Flink (once, detached) | `docker compose up -d --build` |
| **2. Flink logs** | Watch the Flink job's output | `docker compose logs -f taskmanager` |
| **3. Consumer** | Read messages from Kafka | `python -m kafka_lab.consumer` |
| **4. Producer** | Send messages to Kafka | `python -m kafka_lab.producer` |

Suggested order:

### Terminal 1 — start the stack

```bash
docker compose up -d --build
docker compose ps          # kafka and jobmanager/taskmanager should be "running"; kafka-init should be "exited 0"
```

The first build downloads Flink's Python dependencies and takes a few minutes. The `kafka-init` container creates the `lab-messages` topic (3 partitions) and then exits.

To view documentaions:
```bash
docker compose exec taskmanager /opt/pyflink-venv/bin/python -c "from pyflink.datastream import DataStream; help(DataStream.process)"
```

To start registering jobs with the job manager:
```bash
docker compose exec jobmanager /opt/flink/bin/flink run -d -py /opt/jobs/kafka_to_print.py
docker compose exec jobmanager /opt/flink/bin/flink run -d -py /opt/jobs/chunks_to_json.py
```


### Terminal 2 — Flink output (leave running)

```bash
docker compose logs -f taskmanager
```

Messages the job reads show up here as `+I[id, TEXT, sent_at]`. This is where you'll see the Flink side of things.

### Terminal 3 — consumer (leave running)

```bash
python -m kafka_lab.consumer
```

It reads from the beginning of the topic by default. Use `--group <name>` to pick a consumer group (reuse one to see offsets resume), or `--offset-reset latest` to see only new messages.

### Terminal 4 — producer

```bash
python -m kafka_lab.producer                      # 10 messages, 1 second apart
python -m kafka_lab.producer --count 50 --interval 0.2
```

Each logical message is split into 1 to 5 chunks. Every chunk has the same `msg_id` (a UUID), and its `text` says which chunk it is, for example `hello #3 chunk 2 of 4`. The fields are:

- `msg_id`: UUID shared by all chunks of one message
- `partial_msg_idx`: 1-based chunk index
- `partial_total`: how many chunks the message has

The producer prints each chunk on delivery and the consumer prints it on arrival. Watch Terminal 2 at the same time to see Flink pick them up.

## Running the Flink job

The job is not started automatically; you submit it to the cluster. Run these from any terminal in the repo:

```bash
# Submit (detached) — prints a JobID
docker compose exec jobmanager /opt/flink/bin/flink run -d -py /opt/jobs/kafka_to_print.py

# List running jobs
docker compose exec jobmanager /opt/flink/bin/flink list

# Cancel a job
docker compose exec jobmanager /opt/flink/bin/flink cancel <JOB_ID>
```

You can also submit and monitor through the web UI at **http://localhost:8081** (Submit New Job / Running Jobs).

Notes:

- The job uses `scan.startup.mode = 'earliest-offset'`, so when you submit it, it reads everything already in the topic, then keeps going.
- Submitting the job twice starts two independent jobs, each with its own consumer. Cancel the old one first if you want to keep it tidy.
- Output goes to the TaskManager log (Terminal 2), not to the terminal you submitted from.

## Experiment ideas

- Submit the Flink job, then run the producer. Watch the messages arrive in Terminal 2 with near-zero delay.
- Stop the consumer, produce more messages, restart the consumer with the same `--group`. It resumes where it left off.
- Use `--count 30 --interval 0`. Each key maps to a partition, so you'll see messages land across the 3 partitions.
- Cancel the Flink job, produce messages, resubmit it. It starts from the earliest offset and replays the backlog.

## Aggregating chunks

`flink/jobs/aggregate_chunks.py` is a separate job that reads the same topic in its own consumer group. It groups records by `msg_id` and prints one row per message, only after all `partial_total` chunks have arrived. Incomplete messages print nothing.

Submit it the same way as the other job:

```bash
docker compose exec jobmanager /opt/flink/bin/flink run -d -py /opt/jobs/aggregate_chunks.py
```

Its output appears in Terminal 2 as `msg_id, total_chunks, chunks`. You can run both jobs at once.

## Changing the message

The message is defined in one place, `kafka_lab/common.py::build_chunks`, and parsed by the Flink table schemas in `flink/jobs/`.

1. Edit `build_chunks` (and `decode` if you need custom parsing).
2. Edit the `CREATE TABLE lab_messages (...)` columns in each job under `flink/jobs/` to match the new JSON fields.
3. Re-submit the Flink job (cancel the old one first). The Python side needs no restart.

With `json.ignore-parse-errors = 'true'`, records that don't match the Flink schema are silently dropped rather than failing the job. Keep the two in sync.

## Stopping and cleaning up

```bash
docker compose down        # stop containers, keep the image
docker compose down -v     # also remove volumes (none are used right now)
```

## Troubleshooting

- **`Connection refused` / timeouts from the Python scripts**: check `docker compose ps`. The broker must be running and reachable at `localhost:29092`. If you changed the port mapping, set `KAFKA_BOOTSTRAP_SERVERS`.
- **Flink job fails in the UI**: open the job in http://localhost:8081, go to Exceptions. Most often this is a schema mismatch with the JSON.
- **Flink can't reach Kafka**: from inside the containers the broker is `kafka:9092`. The job file uses that address; don't change it to `localhost`.
- **Start over completely**: `docker compose down` then `docker compose up -d --build`.
