# Demo Script (5-7 Minutes)

## 1) 60-Second Architecture Overview

- Open `README.md` architecture diagram.
- Explain flow: simulator -> Kafka -> Flink -> enriched + alerts -> Python API + Java service -> dashboard.

## 2) Run Stack

```bash
cd /Users/mo/Downloads/Project11/surgiflow
make demo
```

## 3) Show Single Demo URL

```bash
open http://localhost:8001/demo
```

The page auto-refreshes and consolidates:

- Data volume
- High/critical rate
- p95 lag
- Alert stats
- Top anomalies
- Full overview payload

## 4) Optional: Show Raw Endpoints if Asked

```bash
curl -s -H "x-api-key: surgiflow-demo-key" http://localhost:8001/v1/demo/overview
curl -s http://localhost:8082/v1/alerts/live
```

## 5) Production Roadmap Close

State how this extends to full Intuitive-style stack:

- Airflow orchestration
- dbt transforms
- Iceberg + Snowflake
- Terraform/EKS/ArgoCD deployment
