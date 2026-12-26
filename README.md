# Kestrel — Streaming Platform

**A portfolio-grade streaming data platform built around Apache Kafka and Apache Spark.**

Kestrel provides a reproducible local environment for event ingestion, stream processing, and interactive inspection. It combines a containerized Kafka KRaft broker, a Spark standalone cluster, runnable PySpark examples, an experimental rainfall anomaly ML pipeline, and an interactive portfolio frontend that presents the infrastructure through live event flow, inspection, and runnable terminal views.

> **Project status:** local development / portfolio project. The frontend works in two modes: **Mock** (illustrative sample data, always available) and **Live** (connects to a local SSE bridge at `:8765` exposing real Kafka events). On a public host without a backend, only Mock is available. The ML model is an exploratory statistical classifier, not a flood warning system.

## What it demonstrates

- Container orchestration with Docker Compose profiles.
- Apache Kafka 4.x in KRaft mode (no ZooKeeper).
- Apache Spark 4.x standalone master and worker.
- PySpark ↔ Kafka integration examples.
- End-to-end rainfall anomaly ML pipeline: Open-Meteo → Kafka → Spark Structured Streaming → Random Forest inference → Kafka.
- Server-Sent Events bridge for streaming Kafka events to the frontend.
- Reproducible configuration through `.env`.
- End-to-end smoke testing.
- GitHub Actions CI for Python syntax, shell syntax, and Compose configuration.
- Interactive portfolio frontend: event flow map, event inspector, what-if simulator, runnable terminal reference.

## Architecture

```text
        Python producer (Open-Meteo hourly rainfall)
                     |
                     v
             Kafka KRaft broker
                :29092
              /        \
             v          v
     rainfall.raw   rainfall.predictions
             |          ^
             v          |
     Spark Structured Streaming
     (Random Forest inference)
             |
             v
     rainfall.predictions
             |
             v
     SSE bridge :8765  -->  Kestrel frontend
     (read-only API)        (Mock or Live mode)

  Spark standalone master :7077 / :8080
  Spark worker            :8081
  JupyterLab              :8888
  Kafka UI                :8090
  Spark History Server    :18080
```

## Repository layout

```text
.
├── .github/workflows/ci.yml
├── examples/
│   ├── 01_roundtrip.py
│   ├── 02_streaming.py
│   └── spark_kafka_demo.ipynb
├── frontend/
│   ├── assets/kestrel-mark.svg
│   ├── index.html
│   ├── styles.css
│   └── app.js
├── jupyter/
│   ├── Dockerfile
│   └── start.sh
├── scripts/
│   ├── rainfall_producer.py
│   ├── rainfall_ml_stream.py
│   ├── rainfall_consumer.py
│   ├── rainfall_dashboard_api.py
│   ├── smoke-test.sh
│   └── validate.sh
├── spark/conf/spark-defaults.conf
├── RAIN_FALL_PIPELINE.md
├── docker-compose.yml
└── README.md
```

## Quick start

### Requirements

- Docker Engine and Docker Compose v2
- Python 3.10+ for the frontend preview and local scripts
- 6 GB+ RAM recommended for the complete Spark + Kafka + Jupyter stack
- Internet access on first startup to pull images and resolve the Spark Kafka connector

### 1. Configure

```bash
cp .env.example .env
```

The defaults target a single-machine local setup. Keep `SPARK_MASTER_IP`, `SPARK_LOCAL_IP`, `KAFKA_ADVERTISE_HOST`, and `KAFKA_BOOTSTRAP` consistent with your environment. Do not commit secrets or machine-specific credentials.

### 2. Start the data platform

```bash
docker compose --profile master up -d --build
docker compose --profile master ps
```

The first run downloads container images and builds the Jupyter image. It may take several minutes and several gigabytes of disk space.

### 3. Open the tools

| Tool | URL |
|---|---|
| Kestrel portfolio | http://localhost:5173 |
| Spark master UI | http://localhost:8080 |
| Spark worker UI | http://localhost:8081 |
| Kafka UI | http://localhost:8090 |
| Spark History Server | http://localhost:18080 |
| JupyterLab | http://localhost:8888 |

Start the frontend in a second terminal:

```bash
python -m http.server 5173 --directory frontend
```

The frontend opens in **Mock** mode by default. Switching to **Live** connects to the SSE bridge at `http://localhost:8765/events`. If the bridge is not running, the UI reports `DISCONNECTED` and stays on Mock.

### 4. Run the end-to-end smoke test

```bash
./scripts/smoke-test.sh
```

The smoke test checks the Compose services, runs a Spark application, verifies Kafka topic access, and executes the Spark ↔ Kafka round-trip example.

### 5. Validate changes before pushing

```bash
./scripts/validate.sh
```

The same baseline checks run in GitHub Actions for pushes and pull requests.

## Useful commands

```bash
# Inspect service state
docker compose --profile master ps

# Follow logs
docker compose logs -f spark-master kafka

# Stop containers but keep data volumes
docker compose --profile master down

# Stop containers and remove local data volumes
docker compose --profile master down -v

# Start optional tools for an existing cluster
docker compose --profile tools up -d
```

## Rainfall ML streaming workload

Kestrel includes an end-to-end rainfall anomaly pipeline:

1. **Producer** (`scripts/rainfall_producer.py`) fetches hourly Jakarta precipitation and weather observations from Open-Meteo and publishes them to Kafka topic `rainfall.raw`.
2. **Training** (`scripts/rainfall_ml_stream.py train`) fits a Spark ML `RandomForestClassifier` on historical Open-Meteo archive data. The positive class is defined as hourly precipitation at or above the 95th percentile of the training period.
3. **Streaming inference** (`scripts/rainfall_ml_stream.py stream`) consumes `rainfall.raw`, applies the trained model, and writes scored events to `rainfall.predictions`.
4. **Consumer** (`scripts/rainfall_consumer.py`) prints prediction events to stdout for inspection.
5. **SSE bridge** (`scripts/rainfall_dashboard_api.py`) exposes both topics to the frontend over Server-Sent Events at `http://localhost:8765/events`.

### Running the pipeline

Training and streaming use `local[*]` mode on `spark-master` so the driver and executor share a filesystem. Spark standalone cluster mode splits driver and executor across containers, which breaks `model.write().save()` unless a shared volume is mounted.

```bash
# 1. install Python deps on host
python3 -m venv .venv
source .venv/bin/activate
pip install confluent-kafka requests flask flask-cors

# 2. install numpy/pandas inside Spark containers
docker compose exec -u root spark-master pip3 install --no-cache-dir numpy pandas
docker compose exec -u root spark-worker pip3 install --no-cache-dir numpy pandas

# 3. prepare writable model directory
docker compose exec -u root spark-master mkdir -p /opt/kestrel/models /opt/kestrel/checkpoints
docker compose exec -u root spark-master chown -R 185:185 /opt/kestrel

# 4. copy the ML script into the container
docker cp scripts/rainfall_ml_stream.py kestrel-spark-master:/tmp/rainfall_ml_stream.py

# 5. train (once)
docker compose exec spark-master bash -c '
  /opt/spark/bin/spark-submit \
    --master "local[*]" \
    /tmp/rainfall_ml_stream.py train
'

# 6. start producer (terminal A)
export KAFKA_BOOTSTRAP=localhost:29092
python scripts/rainfall_producer.py

# 7. start streaming inference (terminal B)
docker compose exec spark-master bash -c '
  /opt/spark/bin/spark-submit \
    --master "local[*]" \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 \
    /tmp/rainfall_ml_stream.py stream
'

# 8. start SSE bridge (terminal C)
python scripts/rainfall_dashboard_api.py
```

Verified output on a sample run: 35,064 training rows, threshold 1.5 mm (95th percentile), anomaly probability 0.9886 for a 2.9 mm event, normal probability 1.0 for 0.0 mm events.

See [`RAIN_FALL_PIPELINE.md`](RAIN_FALL_PIPELINE.md) for extended notes.

## DevOps roadmap

The repository is intentionally structured as an evolving engineering portfolio. The next milestones are:

1. **Observability:** expose Spark and Kafka metrics, deploy Prometheus and Grafana, add dashboards for executor health, JVM metrics, and consumer lag.
2. **CI hardening:** add Dockerfile linting, Trivy image/filesystem scanning, and ephemeral integration tests in pull requests.
3. **Artifact delivery:** build and publish versioned application images to GHCR.
4. **GitOps / Kubernetes:** package services with Helm and deploy to a local Kind or k3s cluster; add Argo CD after manifests are stable.
5. **Public live backend:** expose the SSE bridge through a public HTTPS endpoint (Cloudflare Tunnel or a small deployed service) so the deployed frontend can switch from Mock to Live.

These are planned milestones, not features claimed as completed.

## Frontend notes

The Kestrel frontend (`frontend/`) is a static, responsive portfolio built with plain HTML, CSS, and vanilla JavaScript. It has three tabs:

- **Flow** — interactive architecture map. Click any node to inspect its payload; drag nodes to re-layout the canvas; the connector SVG redraws automatically. Play/Step/Reset controls animate an event through the pipeline. "Inject anomaly" sends a test event to the backend if available.
- **Inspect** — event explorer. Filter by anomaly or normal, scrub the mini timeline, hover the bar chart for tooltip detail, click any bar to jump to that event. The "What-if simulator" shows approximate verdict transitions using the threshold from the backend. Approximate verdicts are labelled `(approx)`; they are not produced by the ML model.
- **Run** — reference terminal. Prints representative commands and expected output for the local pipeline. It does not execute anything on the host.

### Data sources

The frontend supports two data sources:

| Mode | Behaviour |
|---|---|
| **Mock** | Uses a small local sample of events. Always available, including on a public host with no backend. |
| **Live** | Opens an `EventSource` to `${API_BASE}/events`. `API_BASE` is `http://localhost:8765` on localhost and should be set to a public HTTPS URL for hosted deployments. |

Connection states shown in the navbar badge:

- `CONNECTED` — SSE active, live events flowing.
- `RECONNECTING` — SSE dropped, retrying.
- `DISCONNECTED` — backend not reachable from this browser.
- `DEMO` — user explicitly picked Mock.

The frontend never fabricates verdicts in Live mode; `prediction` and `probability` come from the ML pipeline via SSE.

### Public deployment note

If you deploy the frontend to Vercel, GitHub Pages, or similar, the Live mode is unreachable unless you expose the SSE bridge on a public HTTPS URL and point `API_BASE` at it. Mock mode works out of the box and is the recommended default for a public link.

## Security notes

This Compose stack is intended for controlled local development. The inherited single-node Kafka configuration uses PLAINTEXT without SASL/TLS, Spark standalone authentication is not enabled, and the development UIs are unauthenticated. Host networking can expose service ports on the machine's interfaces. Do not expose this configuration to an untrusted network or describe it as production-secure. Restrict access with host firewall rules. Before a production deployment, add authentication, encryption, network isolation, secret management, and least-privilege identities.
