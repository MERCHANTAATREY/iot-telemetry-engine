# IoT Telemetry Validation Engine

An event-driven service that accepts sensor readings, checks them against server-owned rules in an isolated container, and stores accepted and rejected readings separately.

**Stack:** Python, FastAPI, Pydantic v2, Apache Kafka (KRaft), PostgreSQL 16, Docker, Grafana, pytest, GitHub Actions.

```mermaid
flowchart LR
    S[Simulator] --> API[FastAPI gateway]
    API --> RAW[(telemetry-raw)]
    RAW --> W[Worker]
    W <--> SB[Sandbox container]
    W --> DB[(PostgreSQL)]
    W -->|pass| OK[(telemetry-validated)]
    W -->|fail| DLQ[(telemetry-dlq)]
    DB --> G[Grafana]
```

## Quick start

```bash
cp .env.example .env      # then change both passwords
docker compose up --build -d
python3 simulator/load_generator.py
```

API docs: http://localhost:8000/docs. Grafana: http://localhost:3000 (user `admin`).

## Reliability

- Offsets are committed one message at a time, after processing succeeds.
- Database, Kafka and sandbox failures are retried with backoff.
- Malformed events, and events the database rejects as bad data, go to the dead letter topic.
- Delivery is at least once: output topics may receive duplicates. Database inserts ignore duplicate event IDs.

## Security

- Clients cannot send validation code; rules live in `worker/rules.py`.
- Sandbox containers have no network, a read-only file system, memory, CPU and process limits, no capabilities and a non-root user.
- Ports are bound to localhost and passwords come from `.env`.

## Anomaly detection experiment

An offline comparison on **simulated** data with injected overheating, voltage drops, gradual drift and rising vibration:

| Method | Precision | Recall | F1 |
| --- | --- | --- | --- |
| Threshold rule | 1.000 | 0.534 | 0.696 |
| Isolation Forest | 0.873 | 0.813 | 0.842 |

The threshold rule does not check vibration, so it misses those anomalies by design. The data is synthetic and these scores say nothing about real equipment. The model is not yet part of the live pipeline.

```bash
pip install -r ml/requirements.txt
python ml/anomaly_experiment.py
```

## Tests

```bash
pip install -r gateway/requirements.txt -r worker/requirements.txt pytest==8.3.3
pytest -v                   # needs a running Docker daemon
bash scripts/e2e_check.sh   # starts the stack and checks events reach the database
```

## Limitations

- The worker mounts the Docker socket and so has control of the host. Run it only on a development machine.
- The API has no authentication.
- Events are processed one at a time, with a new container for each, so processing is far slower than ingestion.
- A long outage blocks the worker until the dependency returns.
