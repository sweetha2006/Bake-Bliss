"""Publish a marked broker connectivity event (not a bakery order)."""

from datetime import datetime, timezone
import json
import uuid

from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
    retries=5,
)
event = {
    "event_type": "connectivity.check",
    "created_at": datetime.now(timezone.utc).isoformat(),
}
try:
    record = producer.send(
        "cake_orders",
        key=f"CONNECTIVITY-{uuid.uuid4().hex[:12]}",
        value=event,
    ).get(timeout=10)
    print(
        f"Kafka connectivity check acknowledged: topic={record.topic} "
        f"partition={record.partition} offset={record.offset}"
    )
finally:
    producer.close()
