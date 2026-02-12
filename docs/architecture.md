# SurgiFlow Architecture

## Goal

Show an interview-ready vertical slice of a production-minded data platform for robotic surgery telemetry.

## Core Data Path

1. `telemetry-sim` produces raw events to `robot.telemetry.raw.v1`.
2. Flink consumes raw events, computes anomaly score + severity, and emits:
   - `robot.telemetry.enriched.v1`
   - `alerts.v1` for high/critical anomalies
   - `robot.telemetry.dlq.v1` for malformed events / processing failures
3. `api-python` ingests enriched events into Postgres.
4. FastAPI serves summary/reliability endpoints from Postgres.
5. `alert-java` consumes `alerts.v1` and exposes live/ack endpoints.

## Reliability Features

- Flink checkpointing enabled (10s)
- Duplicate-safe write path in Python ingestor via unique `event_id`
- Alert deduplication in Java service using fingerprint + time-window merge
- SRE-style error budget burn-rate endpoint in FastAPI for operational decisioning
- Health endpoints for Python and Java services
- Prometheus metrics and Grafana dashboard

## Productionization Roadmap

Near-term additions after recruiter meeting:

- Airflow orchestration for scheduled batch loads
- dbt models for curated marts
- Iceberg table format for lakehouse compatibility
- Snowflake as analytics warehouse target
- EKS + Terraform + ArgoCD for full cloud deployment
