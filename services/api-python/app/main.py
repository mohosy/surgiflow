import asyncio
import json
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from sqlalchemy import and_, desc, func, select, text
from sqlalchemy.orm import Session

from app.config import get_settings
from app.database import Base, get_db, get_engine, get_session_factory
from app.ingestion import KafkaIngestionWorker
from app.metrics import api_request_latency_seconds, api_requests_total, metrics_response
from app.models import EnrichedEvent

settings = get_settings()
ingestion_worker = KafkaIngestionWorker()


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    index = int(p * (len(values) - 1))
    return float(values[index])


def _pipeline_lag_ms(event: EnrichedEvent) -> float:
    return max(0.0, (event.pipeline_ts - event.event_ts).total_seconds() * 1000.0)


def _fetch_json_from_url(url: str) -> Optional[object]:
    try:
        with urlopen(url, timeout=1.5) as response:
            if response.status != 200:
                return None
            body = response.read().decode("utf-8")
            return json.loads(body)
    except (URLError, HTTPError, TimeoutError, ValueError, OSError):
        return None


def create_app() -> FastAPI:
    app = FastAPI(title=settings.app_name)

    @app.middleware("http")
    async def middleware(request: Request, call_next):
        if settings.require_api_key and request.url.path.startswith("/v1"):
            supplied = request.headers.get("x-api-key", "")
            if supplied != settings.api_key:
                return JSONResponse(status_code=401, content={"detail": "Invalid API key"})

        start = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - start
        path = request.url.path
        api_requests_total.labels(request.method, path, response.status_code).inc()
        api_request_latency_seconds.labels(request.method, path).observe(duration)
        return response

    @app.on_event("startup")
    def on_startup() -> None:
        Base.metadata.create_all(bind=get_engine())
        ingestion_worker.start()

    @app.on_event("shutdown")
    def on_shutdown() -> None:
        ingestion_worker.stop()

    @app.get("/healthz")
    def healthz(db: Session = Depends(get_db)):
        db.execute(text("SELECT 1"))
        return {"status": "ok", "service": "api-python"}

    @app.get("/metrics")
    def metrics():
        return metrics_response()

    @app.get("/v1/procedures/{procedure_id}/summary")
    def procedure_summary(
        procedure_id: str,
        from_ts: Optional[datetime] = Query(default=None, alias="from"),
        to_ts: Optional[datetime] = Query(default=None, alias="to"),
        db: Session = Depends(get_db),
    ):
        filters = [EnrichedEvent.procedure_id == procedure_id]
        if from_ts:
            filters.append(EnrichedEvent.event_ts >= from_ts)
        if to_ts:
            filters.append(EnrichedEvent.event_ts <= to_ts)

        query = select(EnrichedEvent).where(and_(*filters))
        rows = db.execute(query).scalars().all()

        if not rows:
            raise HTTPException(status_code=404, detail="No events found for procedure")

        total = len(rows)
        high_or_critical = sum(1 for row in rows if row.severity in {"HIGH", "CRITICAL"})
        avg_score = sum(row.anomaly_score for row in rows) / total
        avg_metric = sum(row.metric_value for row in rows) / total

        return {
            "procedure_id": procedure_id,
            "event_count": total,
            "high_or_critical": high_or_critical,
            "avg_anomaly_score": round(avg_score, 4),
            "avg_metric_value": round(avg_metric, 4),
        }

    @app.get("/v1/sites/{site_id}/reliability")
    def site_reliability(
        site_id: str,
        from_ts: Optional[datetime] = Query(default=None, alias="from"),
        to_ts: Optional[datetime] = Query(default=None, alias="to"),
        db: Session = Depends(get_db),
    ):
        filters = [EnrichedEvent.site_id == site_id]
        if from_ts:
            filters.append(EnrichedEvent.event_ts >= from_ts)
        if to_ts:
            filters.append(EnrichedEvent.event_ts <= to_ts)

        total = db.scalar(select(func.count()).where(and_(*filters)).select_from(EnrichedEvent))
        if not total:
            raise HTTPException(status_code=404, detail="No events found for site")

        noisy = db.scalar(
            select(func.count())
            .where(and_(*filters, EnrichedEvent.severity.in_(["HIGH", "CRITICAL"])))
            .select_from(EnrichedEvent)
        )
        reliability_score = max(0.0, 1.0 - (noisy / total))

        return {
            "site_id": site_id,
            "total_events": total,
            "high_or_critical": noisy,
            "reliability_score": round(reliability_score, 4),
        }

    @app.get("/v1/ops/slo")
    def slo_summary(
        window_minutes: int = Query(default=60, ge=1, le=7 * 24 * 60),
        db: Session = Depends(get_db),
    ):
        now = datetime.utcnow()
        from_ts = now - timedelta(minutes=window_minutes)
        rows = db.execute(
            select(EnrichedEvent)
            .where(EnrichedEvent.event_ts >= from_ts)
            .order_by(desc(EnrichedEvent.event_ts))
        ).scalars().all()

        if not rows:
            raise HTTPException(status_code=404, detail="No events found for SLO window")

        lags = [_pipeline_lag_ms(row) for row in rows]
        scores = [row.anomaly_score for row in rows]
        high_or_critical = sum(1 for row in rows if row.severity in {"HIGH", "CRITICAL"})

        return {
            "window_minutes": window_minutes,
            "event_count": len(rows),
            "high_or_critical_rate": round(high_or_critical / len(rows), 4),
            "pipeline_lag_ms": {
                "p50": round(_percentile(lags, 0.50), 2),
                "p95": round(_percentile(lags, 0.95), 2),
                "max": round(max(lags), 2),
            },
            "anomaly_score": {
                "p95": round(_percentile(scores, 0.95), 4),
            },
            "latest_event_ts": max(row.event_ts for row in rows).isoformat(),
        }

    @app.get("/v1/anomalies/top")
    def top_anomalies(
        site_id: Optional[str] = Query(default=None),
        procedure_id: Optional[str] = Query(default=None),
        severity: Optional[str] = Query(default=None, pattern="^(LOW|MEDIUM|HIGH|CRITICAL)$"),
        limit: int = Query(default=10, ge=1, le=100),
        db: Session = Depends(get_db),
    ):
        filters = []
        if site_id:
            filters.append(EnrichedEvent.site_id == site_id)
        if procedure_id:
            filters.append(EnrichedEvent.procedure_id == procedure_id)
        if severity:
            filters.append(EnrichedEvent.severity == severity)

        query = select(EnrichedEvent)
        if filters:
            query = query.where(and_(*filters))
        query = query.order_by(desc(EnrichedEvent.anomaly_score), desc(EnrichedEvent.event_ts)).limit(limit)

        rows = db.execute(query).scalars().all()

        return {
            "count": len(rows),
            "items": [
                {
                    "event_id": row.event_id,
                    "event_ts": row.event_ts.isoformat(),
                    "site_id": row.site_id,
                    "procedure_id": row.procedure_id,
                    "metric_name": row.metric_name,
                    "metric_value": row.metric_value,
                    "anomaly_score": row.anomaly_score,
                    "severity": row.severity,
                    "reason": row.reason,
                    "pipeline_lag_ms": round(_pipeline_lag_ms(row), 2),
                }
                for row in rows
            ],
        }

    @app.get("/v1/ops/error-budget")
    def error_budget_summary(
        short_window_minutes: int = Query(default=15, ge=1, le=240),
        long_window_minutes: int = Query(default=60, ge=1, le=7 * 24 * 60),
        slo_target: float = Query(default=0.99, gt=0.0, lt=1.0),
        db: Session = Depends(get_db),
    ):
        if short_window_minutes > long_window_minutes:
            raise HTTPException(status_code=422, detail="short_window_minutes must be <= long_window_minutes")

        now = datetime.utcnow()
        short_from_ts = now - timedelta(minutes=short_window_minutes)
        long_from_ts = now - timedelta(minutes=long_window_minutes)

        rows = db.execute(
            select(EnrichedEvent)
            .where(EnrichedEvent.event_ts >= long_from_ts)
            .order_by(desc(EnrichedEvent.event_ts))
        ).scalars().all()
        if not rows:
            raise HTTPException(status_code=404, detail="No events found for error budget window")

        def _as_utc_naive(ts: datetime) -> datetime:
            if ts.tzinfo is None:
                return ts
            return ts.astimezone(timezone.utc).replace(tzinfo=None)

        def _window_stats(window_from: datetime) -> dict:
            window_rows = [row for row in rows if _as_utc_naive(row.event_ts) >= window_from]
            total = len(window_rows)
            bad_rows = [row for row in window_rows if row.severity in {"HIGH", "CRITICAL"}]
            bad = len(bad_rows)
            bad_rate = (bad / total) if total else 0.0

            metric_counts = Counter(row.metric_name for row in bad_rows)
            top_bad_metrics = [
                {"metric_name": metric_name, "bad_events": count}
                for metric_name, count in metric_counts.most_common(3)
            ]
            return {
                "total_events": total,
                "bad_events": bad,
                "bad_rate": round(bad_rate, 4),
                "top_bad_metrics": top_bad_metrics,
            }

        short_stats = _window_stats(short_from_ts)
        long_stats = _window_stats(long_from_ts)

        error_budget = 1.0 - slo_target
        short_burn = short_stats["bad_rate"] / error_budget
        long_burn = long_stats["bad_rate"] / error_budget

        status = "HEALTHY"
        if short_burn >= 14.0 and long_burn >= 7.0:
            status = "CRITICAL"
        elif short_burn >= 6.0 and long_burn >= 3.0:
            status = "WARNING"

        return {
            "slo_target": round(slo_target, 4),
            "error_budget": round(error_budget, 4),
            "short_window_minutes": short_window_minutes,
            "long_window_minutes": long_window_minutes,
            "short_window": {
                **short_stats,
                "burn_rate": round(short_burn, 3),
            },
            "long_window": {
                **long_stats,
                "burn_rate": round(long_burn, 3),
            },
            "status": status,
        }

    @app.get("/v1/demo/overview")
    def demo_overview(db: Session = Depends(get_db)):
        total_events = int(db.scalar(select(func.count()).select_from(EnrichedEvent)) or 0)
        distinct_sites = int(db.scalar(select(func.count(func.distinct(EnrichedEvent.site_id)))) or 0)
        distinct_procedures = int(db.scalar(select(func.count(func.distinct(EnrichedEvent.procedure_id)))) or 0)
        distinct_robots = int(db.scalar(select(func.count(func.distinct(EnrichedEvent.robot_id)))) or 0)

        if total_events == 0:
            return {
                "status": "warming_up",
                "message": "Waiting for ingested events. Keep simulator running and retry in a few seconds.",
                "data_volume": {
                    "total_events": 0,
                    "distinct_sites": 0,
                    "distinct_procedures": 0,
                    "distinct_robots": 0,
                },
            }

        recent_rows = db.execute(
            select(EnrichedEvent)
            .order_by(desc(EnrichedEvent.event_ts))
            .limit(2000)
        ).scalars().all()
        top_rows = db.execute(
            select(EnrichedEvent)
            .order_by(desc(EnrichedEvent.anomaly_score), desc(EnrichedEvent.event_ts))
            .limit(5)
        ).scalars().all()
        severity_counts = {
            row[0]: int(row[1])
            for row in db.execute(
                select(EnrichedEvent.severity, func.count())
                .group_by(EnrichedEvent.severity)
            ).all()
        }

        lags = [_pipeline_lag_ms(row) for row in recent_rows]
        high_or_critical = sum(1 for row in recent_rows if row.severity in {"HIGH", "CRITICAL"})

        alert_service_base = settings.alert_service_base_url.rstrip("/")
        live_alerts = _fetch_json_from_url(f"{alert_service_base}/v1/alerts/live?limit=5")
        alert_stats = _fetch_json_from_url(f"{alert_service_base}/v1/alerts/stats")

        if not isinstance(live_alerts, list):
            live_alerts = []
        if not isinstance(alert_stats, dict):
            alert_stats = {"status": "unavailable"}

        return {
            "status": "ready",
            "generated_ts": datetime.utcnow().isoformat() + "Z",
            "data_volume": {
                "total_events": total_events,
                "distinct_sites": distinct_sites,
                "distinct_procedures": distinct_procedures,
                "distinct_robots": distinct_robots,
            },
            "pipeline_health": {
                "recent_sample_size": len(recent_rows),
                "high_or_critical_rate": round(high_or_critical / len(recent_rows), 4),
                "pipeline_lag_ms_p95": round(_percentile(lags, 0.95), 2),
                "latest_event_ts": recent_rows[0].event_ts.isoformat(),
            },
            "severity_breakdown": severity_counts,
            "top_anomalies": [
                {
                    "event_id": row.event_id,
                    "event_ts": row.event_ts.isoformat(),
                    "site_id": row.site_id,
                    "procedure_id": row.procedure_id,
                    "metric_name": row.metric_name,
                    "metric_value": row.metric_value,
                    "anomaly_score": row.anomaly_score,
                    "severity": row.severity,
                    "reason": row.reason,
                }
                for row in top_rows
            ],
            "alerts": {
                "stats": alert_stats,
                "live": live_alerts,
            },
        }

    @app.get("/demo", response_class=HTMLResponse)
    def demo_console(key: str = Query(default=settings.api_key)):
        safe_key = json.dumps(key)
        return HTMLResponse(
            f"""
<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>SurgiFlow Demo Console</title>
  <style>
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      background: #0b1020;
      color: #eef3ff;
    }}
    .wrap {{
      max-width: 1000px;
      margin: 24px auto;
      padding: 0 16px;
    }}
    .card {{
      background: #141c33;
      border: 1px solid #253056;
      border-radius: 12px;
      padding: 16px;
      margin-bottom: 16px;
    }}
    .title {{
      margin: 0 0 8px 0;
      font-size: 20px;
    }}
    .sub {{
      margin: 0;
      color: #aab7dc;
      font-size: 14px;
    }}
    .mono {{
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      white-space: pre-wrap;
      word-break: break-word;
      background: #0b1020;
      border: 1px solid #253056;
      border-radius: 8px;
      padding: 12px;
      max-height: 520px;
      overflow: auto;
      margin-top: 12px;
    }}
    .row {{
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 10px;
      margin-top: 12px;
    }}
    .kpi {{
      background: #0f1730;
      border: 1px solid #2a3763;
      border-radius: 8px;
      padding: 10px;
    }}
    .kpi-label {{
      color: #9eb0de;
      font-size: 12px;
    }}
    .kpi-value {{
      font-size: 20px;
      margin-top: 4px;
    }}
    @media (max-width: 900px) {{
      .row {{
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }}
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <h1 class="title">SurgiFlow Demo Console</h1>
      <p class="sub">Single URL for recruiter demo. Auto-refreshes every 3 seconds.</p>
      <p class="sub" id="updated">Loading...</p>
      <div class="row">
        <div class="kpi"><div class="kpi-label">Total Events</div><div class="kpi-value" id="k-total">-</div></div>
        <div class="kpi"><div class="kpi-label">High/Critical Rate</div><div class="kpi-value" id="k-rate">-</div></div>
        <div class="kpi"><div class="kpi-label">p95 Lag (ms)</div><div class="kpi-value" id="k-lag">-</div></div>
        <div class="kpi"><div class="kpi-label">Open Alerts</div><div class="kpi-value" id="k-open">-</div></div>
      </div>
      <div class="mono" id="payload"></div>
    </div>
  </div>
  <script>
    const API_KEY = {safe_key};
    const payloadEl = document.getElementById("payload");
    const updatedEl = document.getElementById("updated");
    async function refresh() {{
      try {{
        const response = await fetch("/v1/demo/overview", {{
          headers: {{
            "x-api-key": API_KEY
          }}
        }});
        const body = await response.json();
        document.getElementById("k-total").textContent = String(body?.data_volume?.total_events ?? 0);
        document.getElementById("k-rate").textContent = String(body?.pipeline_health?.high_or_critical_rate ?? 0);
        document.getElementById("k-lag").textContent = String(body?.pipeline_health?.pipeline_lag_ms_p95 ?? 0);
        document.getElementById("k-open").textContent = String(body?.alerts?.stats?.open_alerts ?? 0);
        payloadEl.textContent = JSON.stringify(body, null, 2);
        updatedEl.textContent = "Last updated: " + new Date().toLocaleTimeString();
      }} catch (error) {{
        payloadEl.textContent = "Demo overview unavailable: " + String(error);
        updatedEl.textContent = "Last updated: " + new Date().toLocaleTimeString();
      }}
    }}
    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>
"""
        )

    @app.get("/v1/alerts/stream")
    async def stream_alerts(
        request: Request,
        since_id: int = Query(default=0, ge=0),
        poll_interval_ms: int = Query(default=1000, ge=200, le=10000),
        limit: int = Query(default=50, ge=1, le=500),
    ):
        async def event_stream():
            last_id = since_id
            while True:
                if await request.is_disconnected():
                    break

                with get_session_factory()() as session:
                    rows = session.execute(
                        select(EnrichedEvent)
                        .where(
                            and_(
                                EnrichedEvent.id > last_id,
                                EnrichedEvent.severity.in_(["HIGH", "CRITICAL"]),
                            )
                        )
                        .order_by(EnrichedEvent.id)
                        .limit(limit)
                    ).scalars().all()

                for row in rows:
                    last_id = row.id
                    payload = {
                        "id": row.id,
                        "event_id": row.event_id,
                        "site_id": row.site_id,
                        "procedure_id": row.procedure_id,
                        "severity": row.severity,
                        "anomaly_score": row.anomaly_score,
                        "reason": row.reason,
                        "event_ts": row.event_ts.isoformat(),
                    }
                    yield f"event: alert\nid: {row.id}\ndata: {json.dumps(payload)}\n\n"

                await asyncio.sleep(poll_interval_ms / 1000.0)

        return StreamingResponse(event_stream(), media_type="text/event-stream")

    return app


app = create_app()
