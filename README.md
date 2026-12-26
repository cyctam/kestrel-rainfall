# Kestrel — Streaming Platform

**A portfolio-grade streaming data platform built around Apache Kafka and Apache Spark.**

Kestrel provides a reproducible local environment for event ingestion, stream processing, and operational inspection. The repository combines a containerized Kafka KRaft broker, a Spark standalone cluster, runnable PySpark examples, and an experimental portfolio frontend that explains the infrastructure through an interactive architecture map and engineering case study.

> **Project status:** local development / portfolio project. The dashboard currently displays clearly labelled illustrative sample telemetry. It is not yet connected to live Spark or Kafka metrics.

![Kestrel wordmark](frontend/assets/kestrel-mark.svg)

## What it demonstrates

- Container orchestration with Docker Compose profiles.
- Apache Kafka 4.x in KRaft mode (no ZooKeeper).
- Apache Spark 4.x standalone master and worker.
- PySpark ↔ Kafka integration examples.
- Reproducible configuration through `.env`.
- End-to-end smoke testing.
- GitHub Actions CI for Python syntax, shell syntax, and Compose configuration.
- An experimental portfolio frontend with an interactive architecture map and engineering case study.

## Architecture

```text
        Python producer / external events
                     |
                     v
             Kafka KRaft broker
                :29092
                     |
              Spark Kafka source
                     |
                     v
            Spark standalone master
                :7077 / :8080
                     |
                Spark worker
                   :8081
                     |
              Stream processing
                     |
          +----------+----------+
          |                     |
      Kafka topics          JupyterLab
                             :8888

  Optional tools: Kafka UI :8090 · Spark History :18080
  Frontend preview: http://localhost:5173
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
│   ├── smoke-test.sh
│   └── validate.sh
├── spark/conf/spark-defaults.conf
├── docker-compose.yml
└── README.md
```

## Quick start

### Requirements

- Docker Engine and Docker Compose v2
- Python 3.10+ (for the frontend preview and local scripts)
- 6 GB+ RAM recommended for the complete Spark + Kafka + Jupyter stack
- Internet access on first startup to pull images and resolve the Spark Kafka connector

### 1. Configure

```bash
cp .env.example .env
```

The defaults target a single-machine local setup. Keep `SPARK_MASTER_IP`,
`SPARK_LOCAL_IP`, `KAFKA_ADVERTISE_HOST`, and `KAFKA_BOOTSTRAP` consistent with
your environment. Do not commit secrets or machine-specific credentials.

### 2. Start the data platform

```bash
docker compose --profile master up -d --build
docker compose --profile master ps
```

The first run downloads container images and builds the Jupyter image. It may take
several minutes and several gigabytes of disk space.

### 3. Open the tools

| Tool | URL |
|---|---|
| Kestrel portfolio | http://localhost:5173 |
| Spark master UI | http://localhost:8080 |
| Spark worker UI | http://localhost:8081 |
| Kafka UI | http://localhost:8090 |
| Spark History Server | http://localhost:18080 |
| JupyterLab | http://localhost:8888 |

Start the frontend in a second terminal from the repository root:

```bash
python -m http.server 5173 --directory frontend
```

The frontend is a static preview. It does not currently call Spark REST APIs,
Kafka exporters, or a metrics backend.

### 4. Run the end-to-end smoke test

```bash
./scripts/smoke-test.sh
```

The smoke test checks the Compose services, runs a Spark application, verifies
Kafka topic access, and executes the Spark ↔ Kafka round-trip example.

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

Kestrel includes an experimental end-to-end rainfall anomaly pipeline: Open-Meteo hourly forecast → `rainfall.raw` Kafka topic → Spark Structured Streaming → Spark ML Random Forest inference → `rainfall.predictions` Kafka topic. Training uses historical Open-Meteo archive data and labels the top 5% of hourly precipitation as the anomaly class. This is an exploratory statistical classifier, not a flood warning system. See [`RAIN_FALL_PIPELINE.md`](RAIN_FALL_PIPELINE.md) for training, streaming, publishing, and inspection commands.

A read-only Server-Sent Events bridge (`scripts/rainfall_dashboard_api.py`) exposes Kafka raw and prediction events to the frontend Live Data Plane inspector. Start it separately as described in `RAIN_FALL_PIPELINE.md`.

## DevOps roadmap

The repository is intentionally structured as an evolving engineering portfolio.
The next milestones are:

1. **Observability:** expose Spark and Kafka metrics, deploy Prometheus and Grafana,
   and add dashboards for executor health, JVM metrics, and consumer lag.
2. **CI hardening:** add Dockerfile linting, Trivy image/filesystem scanning, and
   ephemeral integration tests in pull requests.
3. **Artifact delivery:** build and publish versioned application images to GHCR.
4. **GitOps / Kubernetes:** package services with Helm and deploy to a local Kind
   or k3s cluster; add Argo CD after manifests are stable.
5. **Live dashboard:** provide a small read-only API that aggregates trusted
   metrics from Prometheus and Spark endpoints. Replace demo values only after
   the live data path is implemented and tested.

These are planned milestones, not features claimed as completed.

## Security notes

This Compose stack is intended for controlled local development. The inherited
single-node Kafka configuration uses PLAINTEXT without SASL/TLS, Spark standalone
authentication is not enabled, and the development UIs are unauthenticated.
Host networking can expose service ports on the machine's interfaces. Do not expose
this configuration to an untrusted network or describe it as production-secure.
Restrict access with host firewall rules. Before a production deployment, add
authentication, encryption, network isolation, secret management, and least-privilege
identities.

## Frontend notes

The Kestrel frontend is a static, responsive experimental DevOps portfolio. It presents
the project through an editorial landing page, an interactive architecture map, a
terminal command preview, an engineering build log, and a technology toolkit. The
architecture map describes the project data path; it is not a live topology feed.
The terminal preview does not execute commands. Live observability is a future
milestone requiring metrics exporters and a read-only API.

## Upstream acknowledgement

This project is an adaptation and extension of the supplied `Spark-Kafka-Cluster`
repository. Its existing Compose topology, Spark configuration, Jupyter image setup,
examples, and smoke-test approach form the technical baseline. Kestrel adds a new
project identity, frontend, validation workflow, and portfolio-oriented documentation.

Review the upstream repository's ownership and licensing terms before public
redistribution. No license file was present in the supplied archive, so this
repository does not claim that the upstream code has been relicensed.

## License

No license is currently declared. Add a license only after confirming that all
upstream components may be redistributed under the selected terms.
