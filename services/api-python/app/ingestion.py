import json
import logging
import threading
from collections import deque
from datetime import datetime
from typing import Optional

from kafka import KafkaConsumer
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import get_settings
from app.database import get_session_factory
from app.metrics import (
    duplicate_events_total,
    ingested_events_by_severity_total,
    ingested_events_total,
    invalid_ingest_messages_total,
    pipeline_lag_p95_ms,
)
from app.models import EnrichedEvent

logger = logging.getLogger(__name__)


class KafkaIngestionWorker:
    def __init__(self):
        self.settings = get_settings()
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lag_samples: deque[float] = deque(maxlen=2000)

    def start(self) -> None:
        if self.settings.disable_kafka_ingestion:
            logger.info("Kafka ingestion disabled by configuration")
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3)

    def _run(self) -> None:
        consumer = KafkaConsumer(
            self.settings.enriched_topic,
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            group_id="api-python-ingestor",
            auto_offset_reset="earliest",
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            enable_auto_commit=True,
        )

        while not self._stop_event.is_set():
            records = consumer.poll(timeout_ms=1000, max_records=200)
            if not records:
                continue

            with get_session_factory()() as db:
                for _, messages in records.items():
                    for message in messages:
                        try:
                            self._upsert_enriched_event(db, message.value)
                        except Exception:
                            logger.exception("Failed to ingest message payload: %s", message.value)
                            invalid_ingest_messages_total.inc()
                db.commit()
                count = db.query(EnrichedEvent).count()
                ingested_events_total.set(float(count))
                self._update_lag_metrics()

        consumer.close()

    def _update_lag_metrics(self) -> None:
        if not self._lag_samples:
            return
        sorted_samples = sorted(self._lag_samples)
        # p95 rank approximation good enough for runtime observability.
        index = int(0.95 * (len(sorted_samples) - 1))
        pipeline_lag_p95_ms.set(sorted_samples[index])

    def _upsert_enriched_event(self, db: Session, payload: dict) -> None:
        event_id = payload.get("event_id")
        if not event_id:
            invalid_ingest_messages_total.inc()
            return
        exists = db.execute(
            select(EnrichedEvent).where(EnrichedEvent.event_id == event_id)
        ).scalar_one_or_none()
        if exists:
            duplicate_events_total.inc()
            return

        severity = payload.get("severity", "LOW")
        event_ts = datetime.fromisoformat(payload["event_ts"])
        pipeline_ts = datetime.fromisoformat(payload["pipeline_ts"])
        lag_ms = max(0.0, (pipeline_ts - event_ts).total_seconds() * 1000.0)
        self._lag_samples.append(lag_ms)
        ingested_events_by_severity_total.labels(severity=severity).inc()

        db.add(
            EnrichedEvent(
                event_id=event_id,
                event_ts=event_ts,
                pipeline_ts=pipeline_ts,
                robot_id=payload["robot_id"],
                site_id=payload["site_id"],
                procedure_id=payload["procedure_id"],
                subsystem=payload["subsystem"],
                metric_name=payload["metric_name"],
                metric_value=payload["metric_value"],
                anomaly_score=payload["anomaly_score"],
                severity=severity,
                reason=payload["reason"],
            )
        )
