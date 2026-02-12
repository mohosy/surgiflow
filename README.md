# SurgiFlow

SurgiFlow is a high-signal vertical slice of a cloud-native surgical data platform:

- Synthetic surgical telemetry generation
- Kafka-compatible ingestion (Redpanda)
- Flink real-time anomaly enrichment
- Flink dead-letter queue routing for malformed/invalid payloads
- Python API for procedure/site reliability summaries
- Python API SLO analytics and top-anomaly ranking
- Python API SRE-style error-budget burn-rate analysis
- Java alert service for live alerts and acknowledgments
- Java alert deduplication and operational stats endpoint
- Prometheus + Grafana observability

This project is intentionally aligned with Intuitive's Data Services stack and engineering expectations.

## Architecture

```mermaid
flowchart LR
    A["Telemetry Simulator (Python)"] --> B["Redpanda Topic: robot.telemetry.raw.v1"]
    B --> C["Flink Job (Java)\nAnomaly Scoring + Enrichment"]
    C --> D["Redpanda Topic: robot.telemetry.enriched.v1"]
    C --> E["Redpanda Topic: alerts.v1"]
    C --> L["Redpanda Topic: robot.telemetry.dlq.v1"]
    D --> F["API Python Kafka Ingestor"]
    F --> G["Postgres"]
    G --> H["FastAPI Summary Endpoints"]
    E --> I["Java Alert Service"]
    H --> J["Prometheus"]
    I --> J
    J --> K["Grafana"]
```

## Quick Start

Prereqs:

- Docker Desktop
- `make`
- `python3` (for local tests)

Commands:

```bash
cd /Users/mo/Downloads/Project11/surgiflow
make demo
```

One-command launcher from the parent directory:

```bash
cd /Users/mo/Downloads/Project11 && make launch
```

Primary demo URL (single page for recruiter walkthrough):

- `http://localhost:8001/demo`

`make demo` will:

1. Build images
2. Start the stack
3. Seed telemetry data
4. Run smoke checks

## Endpoints

Python API (`http://localhost:8001`):

- `x-api-key` header required on all `/v1/*` routes (default: `surgiflow-demo-key`)
- `GET /demo` (single consolidated dashboard page)
- `GET /healthz`
- `GET /v1/demo/overview`
- `GET /v1/procedures/{procedure_id}/summary`
- `GET /v1/sites/{site_id}/reliability?from=...&to=...`
- `GET /v1/ops/slo?window_minutes=...`
- `GET /v1/ops/error-budget?short_window_minutes=...&long_window_minutes=...&slo_target=...`
- `GET /v1/anomalies/top?site_id=...&severity=...&limit=...`
- `GET /v1/alerts/stream` (SSE)
- `GET /metrics`

Java alert service (`http://localhost:8082`):

- `GET /actuator/health`
- `GET /v1/alerts/live?severity=...&status=...&limit=...`
- `POST /v1/alerts/{alert_id}/ack`
- `GET /v1/alerts/stats`

Observability:

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (admin/admin)

## Development

Run tests:

```bash
make test
```

Bring stack up/down manually:

```bash
make up
make down
```

Seed extra events:

```bash
make seed
```

## Kubernetes Manifests

Local-ready manifests are under `/Users/mo/Downloads/Project11/surgiflow/k8s`.

Apply in order:

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/
```

## Demo Walkthrough

See:

- `/Users/mo/Downloads/Project11/surgiflow/docs/demo-script.md`
- `/Users/mo/Downloads/Project11/surgiflow/docs/case-study.md`
- `/Users/mo/Downloads/Project11/surgiflow/docs/intuitive-role-mapping.md`
