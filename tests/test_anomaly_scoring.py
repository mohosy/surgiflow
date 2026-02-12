from app.anomaly import score_metric


def test_pressure_critical_score():
    score, severity, reason = score_metric("pressure", 130.0)
    assert score == 1.0
    assert severity == "CRITICAL"
    assert "Pressure" in reason


def test_latency_high_score():
    score, severity, reason = score_metric("latency_ms", 450.0)
    assert score >= 0.75
    assert severity in {"HIGH", "CRITICAL"}
    assert "latency" in reason.lower()


def test_normal_metric_low_score():
    score, severity, reason = score_metric("temperature", 37.0)
    assert score == 0.0
    assert severity == "LOW"
    assert reason == "Within expected range"
