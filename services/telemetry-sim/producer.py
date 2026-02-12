import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jsonschema import validate
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BOOTSTRAP = "redpanda:9092"
RAW_TOPIC = "robot.telemetry.raw.v1"

SCHEMA_CANDIDATES = [
    Path("/app/schemas/robot.telemetry.raw.v1.json"),
    Path(__file__).resolve().parent / "schemas" / "robot.telemetry.raw.v1.json",
    Path.cwd() / "schemas" / "robot.telemetry.raw.v1.json",
]

for schema_path in SCHEMA_CANDIDATES:
    if schema_path.exists():
        with schema_path.open("r", encoding="utf-8") as f:
            RAW_SCHEMA = json.load(f)
        break
else:
    raise FileNotFoundError("robot.telemetry.raw.v1 schema was not found")


def create_topics(bootstrap_servers: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="telemetry-sim-admin")
    try:
        admin.create_topics([NewTopic(name=RAW_TOPIC, num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def _baseline(metric_name: str) -> float:
    if metric_name == "pressure":
        return random.gauss(58.0, 8.0)
    if metric_name == "temperature":
        return random.gauss(36.8, 1.3)
    if metric_name == "latency_ms":
        return random.gauss(130.0, 30.0)
    return random.gauss(3.5, 0.8)


def _inject_spike(metric_name: str, value: float) -> float:
    if random.random() > 0.08:
        return value

    spikes = {
        "pressure": (20, 55),
        "temperature": (4, 10),
        "latency_ms": (180, 450),
        "vibration": (4, 12),
    }
    lo, hi = spikes[metric_name]
    return value + random.uniform(lo, hi)


def generate_event(seq_no: int) -> dict:
    metric_name = random.choice(["pressure", "temperature", "latency_ms", "vibration"])
    units = {
        "pressure": "kPa",
        "temperature": "C",
        "latency_ms": "ms",
        "vibration": "mm_s",
    }
    value = _inject_spike(metric_name, _baseline(metric_name))
    event_time = datetime.now(timezone.utc)
    if random.random() < 0.06:
        # Inject occasional late events to exercise out-of-order handling paths.
        event_time -= timedelta(seconds=random.randint(5, 45))

    event = {
        "event_id": str(uuid.uuid4()),
        "event_ts": event_time.isoformat(),
        "robot_id": f"robot-{random.randint(1, 5):02d}",
        "site_id": f"site-{random.randint(1, 3):02d}",
        "procedure_id": f"proc-{random.randint(1, 20):03d}",
        "subsystem": random.choice(["arm", "vision", "controller"]),
        "metric_name": metric_name,
        "metric_value": round(value, 3),
        "unit": units[metric_name],
        "seq_no": seq_no,
    }
    validate(instance=event, schema=RAW_SCHEMA)
    return event


def send_events(args: argparse.Namespace) -> None:
    create_topics(args.bootstrap_servers)
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        linger_ms=5,
    )

    seq = args.start_seq
    sent = 0
    target = args.count if args.mode == "seed" else None

    while True:
        event = generate_event(seq)
        producer.send(RAW_TOPIC, value=event)
        seq += 1
        sent += 1

        if sent % 200 == 0:
            producer.flush()

        if target is not None and sent >= target:
            break

        time.sleep(args.interval)

    producer.flush()
    producer.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SurgiFlow telemetry simulator")
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP)
    parser.add_argument("--mode", choices=["stream", "seed"], default="stream")
    parser.add_argument("--count", type=int, default=600)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--start-seq", type=int, default=0)
    return parser.parse_args()


if __name__ == "__main__":
    send_events(parse_args())
