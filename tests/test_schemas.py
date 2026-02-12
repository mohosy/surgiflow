import json
from pathlib import Path

import pytest
from jsonschema import ValidationError, validate

ROOT = Path(__file__).resolve().parents[1]


def _load(name: str) -> dict:
    with (ROOT / "schemas" / name).open("r", encoding="utf-8") as f:
        return json.load(f)


def test_raw_schema_accepts_valid_payload():
    schema = _load("robot.telemetry.raw.v1.json")
    payload = {
        "event_id": "evt-12345678",
        "event_ts": "2026-02-12T10:00:00+00:00",
        "robot_id": "robot-01",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "subsystem": "arm",
        "metric_name": "pressure",
        "metric_value": 72.1,
        "unit": "kPa",
        "seq_no": 1,
    }
    validate(instance=payload, schema=schema)


def test_raw_schema_rejects_invalid_metric_name():
    schema = _load("robot.telemetry.raw.v1.json")
    payload = {
        "event_id": "evt-12345678",
        "event_ts": "2026-02-12T10:00:00+00:00",
        "robot_id": "robot-01",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "subsystem": "arm",
        "metric_name": "invalid",
        "metric_value": 72.1,
        "unit": "kPa",
        "seq_no": 1,
    }
    with pytest.raises(ValidationError):
        validate(instance=payload, schema=schema)


def test_alert_schema_rejects_missing_required_field():
    schema = _load("alerts.v1.json")
    payload = {
        "alert_id": "a-1",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "severity": "HIGH",
        "message": "Pressure spike",
        "status": "OPEN"
    }
    with pytest.raises(ValidationError):
        validate(instance=payload, schema=schema)


def test_enriched_schema_accepts_extended_payload():
    schema = _load("robot.telemetry.enriched.v1.json")
    payload = {
        "event_id": "evt-12345678",
        "event_ts": "2026-02-12T10:00:00+00:00",
        "robot_id": "robot-01",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "subsystem": "arm",
        "metric_name": "pressure",
        "metric_value": 102.5,
        "unit": "kPa",
        "seq_no": 10,
        "anomaly_score": 0.9,
        "severity": "CRITICAL",
        "reason": "Pressure spike detected",
        "pipeline_ts": "2026-02-12T10:00:02+00:00",
        "event_age_ms": 2000,
        "lag_bucket": "LOW",
        "anomaly_band": "SEVERE",
        "dedupe_key": "site-01|proc-001|pressure|critical",
    }
    validate(instance=payload, schema=schema)


def test_enriched_schema_rejects_missing_lag_bucket():
    schema = _load("robot.telemetry.enriched.v1.json")
    payload = {
        "event_id": "evt-12345678",
        "event_ts": "2026-02-12T10:00:00+00:00",
        "robot_id": "robot-01",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "subsystem": "arm",
        "metric_name": "pressure",
        "metric_value": 102.5,
        "unit": "kPa",
        "seq_no": 10,
        "anomaly_score": 0.9,
        "severity": "CRITICAL",
        "reason": "Pressure spike detected",
        "pipeline_ts": "2026-02-12T10:00:02+00:00",
        "event_age_ms": 2000,
        "anomaly_band": "SEVERE",
        "dedupe_key": "site-01|proc-001|pressure|critical",
    }
    with pytest.raises(ValidationError):
        validate(instance=payload, schema=schema)
