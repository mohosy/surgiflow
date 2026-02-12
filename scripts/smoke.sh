#!/usr/bin/env bash
set -euo pipefail

API_KEY=${API_KEY:-surgiflow-demo-key}

echo "Checking API health..."
curl -sf http://localhost:8001/healthz >/dev/null

echo "Checking Java service health..."
curl -sf http://localhost:8082/actuator/health >/dev/null

echo "Fetching site reliability..."
SITE_PAYLOAD=$(curl -sf -H "x-api-key: ${API_KEY}" http://localhost:8001/v1/sites/site-01/reliability || true)
echo "Site reliability response: ${SITE_PAYLOAD}"

echo "Fetching SLO summary..."
SLO_PAYLOAD=$(curl -sf -H "x-api-key: ${API_KEY}" "http://localhost:8001/v1/ops/slo?window_minutes=120")
echo "SLO response: ${SLO_PAYLOAD}"

echo "Fetching error-budget burn-rate summary..."
ERROR_BUDGET_PAYLOAD=$(curl -sf -H "x-api-key: ${API_KEY}" "http://localhost:8001/v1/ops/error-budget?short_window_minutes=15&long_window_minutes=120&slo_target=0.99")
echo "Error-budget response: ${ERROR_BUDGET_PAYLOAD}"

echo "Fetching top anomalies..."
TOP_PAYLOAD=$(curl -sf -H "x-api-key: ${API_KEY}" "http://localhost:8001/v1/anomalies/top?limit=3")
echo "Top anomalies response: ${TOP_PAYLOAD}"

echo "Fetching live alerts..."
ALERTS_PAYLOAD=$(curl -sf http://localhost:8082/v1/alerts/live)
ALERTS_PREVIEW=$(ALERTS_PAYLOAD="${ALERTS_PAYLOAD}" python3 - <<'PY'
import json
import os

try:
    payload = json.loads(os.environ["ALERTS_PAYLOAD"])
except Exception:
    print("[]")
    raise SystemExit

if isinstance(payload, list):
    print(json.dumps(payload[:5]))
else:
    print(json.dumps(payload))
PY
)
echo "Alerts response (first 5): ${ALERTS_PREVIEW}"

ALERT_ID=$(ALERTS_PAYLOAD="${ALERTS_PAYLOAD}" python3 - <<'PY'
import json
import os

try:
    payload = json.loads(os.environ["ALERTS_PAYLOAD"])
except Exception:
    print("")
    raise SystemExit

if isinstance(payload, list) and payload:
    print(payload[0].get("alert_id", ""))
else:
    print("")
PY
)

if [[ -n "${ALERT_ID}" ]]; then
  echo "Acking alert ${ALERT_ID}"
  curl -sf -X POST "http://localhost:8082/v1/alerts/${ALERT_ID}/ack" >/dev/null
else
  echo "No alert yet to ack."
fi

echo "Fetching alert stats..."
curl -sf http://localhost:8082/v1/alerts/stats >/dev/null

echo "Smoke checks passed."
