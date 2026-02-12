from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.responses import Response

api_requests_total = Counter(
    "surgiflow_api_requests_total",
    "Total API requests",
    ["method", "path", "status"],
)

api_request_latency_seconds = Histogram(
    "surgiflow_api_request_latency_seconds",
    "Latency for API requests",
    ["method", "path"],
)

ingested_events_total = Gauge(
    "surgiflow_ingested_events_total", "Total enriched events written to Postgres"
)

ingested_events_by_severity_total = Counter(
    "surgiflow_ingested_events_by_severity_total",
    "Total enriched events by severity",
    ["severity"],
)

duplicate_events_total = Counter(
    "surgiflow_duplicate_events_total",
    "Total duplicate events skipped by ingestion",
)

invalid_ingest_messages_total = Counter(
    "surgiflow_invalid_ingest_messages_total",
    "Total invalid Kafka payloads ignored by ingestion worker",
)

pipeline_lag_p95_ms = Gauge(
    "surgiflow_pipeline_lag_p95_ms",
    "Rolling p95 pipeline lag in milliseconds based on ingested events",
)


def metrics_response() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
