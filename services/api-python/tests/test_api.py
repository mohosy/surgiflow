from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    db_path = tmp_path / "api.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+pysqlite:///{db_path}")
    monkeypatch.setenv("DISABLE_KAFKA_INGESTION", "true")
    monkeypatch.setenv("REQUIRE_API_KEY", "true")
    monkeypatch.setenv("API_KEY", "test-key")

    from app.config import get_settings
    from app.database import get_engine, get_session_factory

    get_settings.cache_clear()
    get_engine.cache_clear()
    get_session_factory.cache_clear()

    from app.database import Base, get_engine as current_engine, get_session_factory as current_session_factory
    from app.main import create_app

    Base.metadata.create_all(bind=current_engine())
    app = create_app()

    with TestClient(app) as test_client:
        yield test_client, current_session_factory()


def _auth_headers() -> dict:
    return {"x-api-key": "test-key"}


def _insert_event(session_factory, **overrides):
    from app.models import EnrichedEvent

    base_ts = datetime.now(timezone.utc).replace(microsecond=0)
    payload = {
        "event_id": "evt-001",
        "event_ts": base_ts,
        "pipeline_ts": base_ts + timedelta(seconds=2),
        "robot_id": "robot-01",
        "site_id": "site-01",
        "procedure_id": "proc-001",
        "subsystem": "arm",
        "metric_name": "pressure",
        "metric_value": 92.0,
        "anomaly_score": 0.82,
        "severity": "HIGH",
        "reason": "Pressure spike detected",
    }
    payload.update(overrides)

    with session_factory() as session:
        session.add(EnrichedEvent(**payload))
        session.commit()


def test_healthz(client):
    test_client, _ = client
    response = test_client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_v1_requires_api_key(client):
    test_client, _ = client
    response = test_client.get("/v1/procedures/proc-001/summary")
    assert response.status_code == 401


def test_summary_404_when_no_data(client):
    test_client, _ = client
    response = test_client.get("/v1/procedures/proc-404/summary", headers=_auth_headers())
    assert response.status_code == 404


def test_summary_returns_aggregates(client):
    test_client, session_factory = client
    _insert_event(session_factory)
    _insert_event(
        session_factory,
        event_id="evt-002",
        metric_value=45.0,
        anomaly_score=0.1,
        severity="LOW",
        reason="Within expected range",
    )

    response = test_client.get("/v1/procedures/proc-001/summary", headers=_auth_headers())
    assert response.status_code == 200
    body = response.json()
    assert body["event_count"] == 2
    assert body["high_or_critical"] == 1


def test_reliability_endpoint_returns_score(client):
    test_client, session_factory = client
    _insert_event(session_factory, event_id="evt-011", site_id="site-02", procedure_id="proc-021")
    _insert_event(
        session_factory,
        event_id="evt-012",
        site_id="site-02",
        procedure_id="proc-021",
        anomaly_score=0.05,
        severity="LOW",
        metric_value=37.0,
        metric_name="temperature",
    )

    response = test_client.get("/v1/sites/site-02/reliability", headers=_auth_headers())
    assert response.status_code == 200
    body = response.json()
    assert body["total_events"] == 2
    assert 0.0 <= body["reliability_score"] <= 1.0


def test_slo_endpoint_returns_lag_stats(client):
    test_client, session_factory = client
    _insert_event(session_factory, event_id="evt-201")
    _insert_event(
        session_factory,
        event_id="evt-202",
        pipeline_ts=datetime(2026, 2, 12, 10, 0, 20, tzinfo=timezone.utc),
        anomaly_score=0.94,
        severity="CRITICAL",
    )

    response = test_client.get("/v1/ops/slo?window_minutes=60", headers=_auth_headers())
    assert response.status_code == 200
    body = response.json()
    assert body["event_count"] == 2
    assert body["pipeline_lag_ms"]["p95"] >= body["pipeline_lag_ms"]["p50"]
    assert body["anomaly_score"]["p95"] > 0


def test_top_anomalies_respects_filters(client):
    test_client, session_factory = client
    _insert_event(
        session_factory,
        event_id="evt-301",
        site_id="site-03",
        procedure_id="proc-042",
        anomaly_score=0.91,
        severity="CRITICAL",
        metric_name="temperature",
    )
    _insert_event(
        session_factory,
        event_id="evt-302",
        site_id="site-03",
        procedure_id="proc-042",
        anomaly_score=0.6,
        severity="MEDIUM",
        metric_name="pressure",
    )

    response = test_client.get(
        "/v1/anomalies/top?site_id=site-03&severity=CRITICAL&limit=5",
        headers=_auth_headers(),
    )
    assert response.status_code == 200
    body = response.json()
    assert body["count"] == 1
    assert body["items"][0]["severity"] == "CRITICAL"


def test_error_budget_endpoint_returns_burn_rates(client):
    test_client, session_factory = client
    _insert_event(
        session_factory,
        event_id="evt-401",
        severity="CRITICAL",
        anomaly_score=0.98,
        metric_name="pressure",
    )
    _insert_event(
        session_factory,
        event_id="evt-402",
        severity="HIGH",
        anomaly_score=0.84,
        metric_name="pressure",
    )
    _insert_event(
        session_factory,
        event_id="evt-403",
        severity="LOW",
        anomaly_score=0.03,
        metric_name="temperature",
    )

    response = test_client.get(
        "/v1/ops/error-budget?short_window_minutes=60&long_window_minutes=120&slo_target=0.99",
        headers=_auth_headers(),
    )
    assert response.status_code == 200
    body = response.json()
    assert body["short_window"]["total_events"] == 3
    assert body["short_window"]["bad_events"] == 2
    assert body["short_window"]["burn_rate"] > 0
    assert body["status"] in {"HEALTHY", "WARNING", "CRITICAL"}
    assert body["short_window"]["top_bad_metrics"][0]["metric_name"] == "pressure"


def test_error_budget_rejects_invalid_window_order(client):
    test_client, _ = client
    response = test_client.get(
        "/v1/ops/error-budget?short_window_minutes=120&long_window_minutes=60",
        headers=_auth_headers(),
    )
    assert response.status_code == 422


def test_demo_overview_returns_consolidated_payload(client):
    test_client, session_factory = client
    _insert_event(session_factory, event_id="evt-501", site_id="site-09", procedure_id="proc-090")
    _insert_event(
        session_factory,
        event_id="evt-502",
        site_id="site-09",
        procedure_id="proc-090",
        severity="LOW",
        anomaly_score=0.05,
        metric_name="temperature",
    )

    response = test_client.get("/v1/demo/overview", headers=_auth_headers())
    assert response.status_code == 200
    body = response.json()
    assert body["status"] in {"ready", "warming_up"}
    assert "data_volume" in body
    if body["status"] == "ready":
        assert body["data_volume"]["total_events"] >= 2
        assert "pipeline_health" in body
        assert "alerts" in body


def test_demo_page_renders_without_auth(client):
    test_client, _ = client
    response = test_client.get("/demo")
    assert response.status_code == 200
    assert "SurgiFlow Demo Console" in response.text
