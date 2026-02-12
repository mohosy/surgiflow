def score_metric(metric_name: str, metric_value: float) -> tuple[float, str, str]:
    score = 0.0
    reason = "Within expected range"

    thresholds = {
        "pressure": (80.0, 120.0, "Pressure spike detected"),
        "temperature": (39.5, 45.0, "Temperature above expected range"),
        "latency_ms": (260.0, 600.0, "Control-path latency elevated"),
        "vibration": (7.0, 15.0, "Instrument vibration elevated"),
    }

    if metric_name in thresholds:
        low, high, message = thresholds[metric_name]
        if metric_value > low:
            if metric_value >= high:
                score = 1.0
            else:
                score = min(1.0, 0.5 + (metric_value - low) / (high - low) * 0.5)
            reason = message

    if score >= 0.9:
        severity = "CRITICAL"
    elif score >= 0.75:
        severity = "HIGH"
    elif score >= 0.5:
        severity = "MEDIUM"
    else:
        severity = "LOW"

    return round(score, 3), severity, reason
