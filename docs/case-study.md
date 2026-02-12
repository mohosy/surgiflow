# Case Study: SurgiFlow

## Problem

How can a data team transform noisy robotic telemetry into reliable, actionable insights for engineers and operators?

## Solution

SurgiFlow implements a streaming-first architecture that ingests raw telemetry, computes anomaly intelligence in real time, persists enriched records for analytics APIs, and exposes live alerts.

## Technical Highlights

- Kafka-compatible distributed ingestion with Redpanda
- Stateful stream processing with Apache Flink
- DLQ routing for bad payloads and richer stream metadata (lag buckets, dedupe keys)
- SRE-focused error budget burn-rate analytics API for proactive incident posture
- Dual-language backend execution:
  - Python FastAPI for analytics APIs and ingestion worker
  - Java Spring Boot for live alert lifecycle, dedupe, and stats
- Operational visibility via Prometheus + Grafana

## Measurable Outcomes (demo environment)

- End-to-end anomaly path runs continuously in local cluster
- API and alert services expose production-style health and metrics endpoints
- One-command demo bootstrap (`make demo`) for reproducibility

## Why This Is Relevant to Intuitive

- Mirrors Data Services intern requirements:
  - AWS/Kubernetes-oriented architecture
  - Streaming + APIs + data pipeline reliability
  - Strong testing and schema discipline
  - Python and Java stack alignment
