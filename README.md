# Real-Time IoT & Edge Telemetry Validation Engine

[![CI Pipeline](https://shields.io)](.github/workflows/ci.yml)
[![Python 3.11](https://shields.io)](https://python.org)
[![FastAPI](https://shields.io)](https://tiangolo.com)
[![Apache Kafka](https://shields.io)](https://apache.org)
[![Docker](https://shields.io)](https://docker.com)
[![PostgreSQL](https://shields.io)](https://postgresql.org)

An event-driven, fault-tolerant **IoT & Edge Telemetry Validation Engine** designed to ingest high-frequency sensor streams, execute dynamic device validation rules inside **zero-trust, network-isolated Docker micro-containers**, and route clean vs. anomalous events across Apache Kafka, PostgreSQL, and Grafana.

---

## System Architecture

```mermaid
flowchart LR
    Edge["IoT Edge Fleet\n(Sensors & Simulator)"] -->|POST /api/v1/telemetry| API["FastAPI Gateway\n(Pydantic v2 Schema Guard)"]
    API -->|202 Accepted / Async Produce| RawTopic[("Kafka: telemetry-raw\n(KRaft Broker)")]
    RawTopic -->|At-Least-Once Consume| Worker["Async Sandbox Worker\n(Python + Docker SDK)"]
    
    subgraph Sandbox ["Zero-Trust Ephemeral Micro-Container"]
        direction TB
        Isolated["network_mode='none'\n64MB RAM | 0.25 CPU | Read-Only FS"]
    end
    
    Worker <-->|Execute & Auto-Destroy| Sandbox
    Worker -->|Pass| ValidTopic[("Kafka: telemetry-validated")]
    Worker -->|Fail / Timeout / Block| DLQTopic[("Kafka: telemetry-dlq")]
    Worker -->|Idempotent Batch Sink| PG[("PostgreSQL 16\n(Metrics & Anomalies)")]
    PG -->|Live SQL Queries| Grafana["Grafana Observability\n(Dashboard :3000)"]
```

---

## Key Engineering Highlights

* **Non-Blocking Ingestion Gateway (`gateway/`):** Built with **FastAPI** and **Pydantic v2** to validate incoming telemetry schemas and partition events by `device_id` on Apache Kafka (`acks=all`, idempotent producer), decoupling burst ingestion (`275+ req/sec` locally) from downstream compute.
* **Zero-Trust Container Sandboxing (`worker/sandbox.py`):** Untrusted edge Python validation rules are executed inside ephemeral `python:3.11-slim` micro-containers hardened with:
  * `network_mode="none"` (complete outbound/inbound network isolation)
  * `mem_limit="64m"` & `nano_cpus=250_000_000` (strict resource quotas)
  * `pids_limit=32` & `read_only=True` (fork-bomb & filesystem tamper protection)
  * Hard execution timeouts (`5s`) to terminate infinite loops cleanly.
* **Dead Letter Queue (DLQ) & Fault Tolerance (`worker/main.py`):** Manual Kafka offset commits (`enable_auto_commit=False`) ensure **at-least-once delivery**. Threshold violations, syntax errors, and network escape attempts are isolated into `telemetry-dlq` without halting stream throughput.
* **Time-Series Persistence & Live Observability (`db/`, `observability/`):** Validated telemetry and DLQ diagnostics persist idempotently into **PostgreSQL 16** (`ON CONFLICT DO NOTHING`) and visualize in real time via an auto-provisioned **Grafana** dashboard.

---

## Live Observability Dashboard

> *Tip: Save your Grafana screenshot (`http://localhost:3000`) as `docs/images/grafana-dashboard.png` to display it right here on GitHub.*

![Grafana IoT Telemetry Observability Dashboard](docs/images/grafana-dashboard.png)

---

## Quick Start (One-Command Local Deployment)

### 1. Boot the Entire Stack
```bash
docker compose up --build -d
```

### 2. Run the Multi-Device Edge Traffic Simulator
```bash
SIM_TOTAL_EVENTS=50 SIM_CONCURRENCY=5 python3 simulator/load_generator.py
```

### 3. Explore Live Endpoints
* **Interactive API Docs (Swagger UI):** `http://localhost:8000/docs`
* **Live Grafana Observability Dashboard:** `http://localhost:3000` (`admin` / `admin`)

### 4. Run Automated Security & Schema Tests
```bash
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v "$(pwd):/workspace" -w /workspace python:3.11-slim bash -c "
pip install -q pytest==8.3.3 pydantic==2.9.2 docker==7.1.0 && pytest -v
"
```

---

## Project Structure

```text
iot-telemetry-engine/
├── .github/workflows/ci.yml        # Automated CI build & pytest security checks
├── db/init.sql                     # PostgreSQL schema & indexes
├── gateway/                        # FastAPI async ingestion gateway & Pydantic v2 models
├── observability/grafana/          # Auto-provisioned Grafana datasources & dashboards
├── simulator/load_generator.py     # Concurrent multi-device sensor & fault generator
├── tests/test_pipeline.py          # Pytest unit & container-isolation test suite
├── worker/                         # Kafka consumer, Docker SDK sandbox & PostgreSQL sink
└── docker-compose.yml              # Full 5-service local orchestration stack
```
