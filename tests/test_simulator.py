import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCER_PATH = ROOT / "services" / "telemetry-sim" / "producer.py"

spec = importlib.util.spec_from_file_location("telemetry_producer", PRODUCER_PATH)
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


def test_generate_event_has_required_fields():
    event = producer.generate_event(42)
    required = {
        "event_id",
        "event_ts",
        "robot_id",
        "site_id",
        "procedure_id",
        "subsystem",
        "metric_name",
        "metric_value",
        "unit",
        "seq_no",
    }
    assert required.issubset(event.keys())
    assert event["seq_no"] == 42


def test_generate_event_metric_name_in_expected_set():
    metric_names = {producer.generate_event(i)["metric_name"] for i in range(20)}
    assert metric_names.issubset({"pressure", "temperature", "latency_ms", "vibration"})


def test_injected_values_can_create_spike():
    seen_spike = False
    for _ in range(300):
        event = producer.generate_event(1)
        if event["metric_name"] == "pressure" and event["metric_value"] > 90:
            seen_spike = True
            break
    assert seen_spike
