# Intuitive Role Mapping

## Job Requirement -> SurgiFlow Evidence

- **AWS/Kubernetes data pipelines**
  - Docker Compose implementation now
  - Kubernetes manifests in `/Users/mo/Downloads/Project11/surgiflow/k8s`
  - Cloud migration plan documented for AWS (EKS, S3, Snowflake)

- **Big-data tooling (Kafka/Flink/dbt/Airflow/Iceberg/Snowflake)**
  - Implemented now: Redpanda(Kafka API), Flink
  - Documented next phase: Airflow/dbt/Iceberg/Snowflake integration

- **Develop APIs and microservices**
  - Python FastAPI reliability APIs
  - Python SLO, error-budget burn-rate, and anomaly-ranking APIs + SSE stream
  - Java Spring Boot alert service
  - Java alert deduplication + alert stats endpoint

- **Testing and reliability**
  - JSON schema validation for event contracts
  - Pytest suite for schema, anomaly scoring, and API contracts
  - Flink DLQ output for malformed events
  - Service health checks + metrics

- **Security and engineering hygiene**
  - API key protection on `/v1/*` endpoints
  - No hard-coded external credentials
  - Reproducible startup via `make demo`
  - Clean separation of contracts, services, infra, and docs
