import json
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
import os

bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Deliberately out-of-range / invalid events to test the DLQ
bad_events = [
    {
        "event_id": str(uuid.uuid4()),
        "event_type": "temperature",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "device_id": "dev_999",
        "room": "attic",
        "source": "simulator",
        "value": 999.9,  # way outside -20 to 130 range
        "unit": "F",
    },
    {
        "event_id": str(uuid.uuid4()),
        "event_type": "humidity",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "device_id": "dev_998",
        "room": "basement",
        "source": "simulator",
        "value": -50.0,  # outside 0 to 100 range
        "unit": "%",
    },
    {
        "event_id": str(uuid.uuid4()),
        "event_type": "unknown_sensor_type",  # invalid event_type entirely
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "device_id": "dev_997",
        "room": "garage",
        "source": "simulator",
        "value": 5.0,
        "unit": "n/a",
    },
]

for event in bad_events:
    producer.send("smart-home.events", value=event)
    print(f"Sent bad event: {event}")
    time.sleep(0.5)

producer.flush()
print("Done injecting bad events.")
