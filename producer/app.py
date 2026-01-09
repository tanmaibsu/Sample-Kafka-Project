import json
import os
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI
from pydantic import BaseModel
from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events.v1")

app = FastAPI(title="Tiny Kafka Producer")

producer = Producer({"bootstrap.servers": BOOTSTRAP})


class EventIn(BaseModel):
    user_id: str
    action: str
    metadata: dict | None = None


def delivery_report(err, msg):
    if err is not None:
        print(f"DELIVERY FAILED: {err}")
    else:
        print(f"DELIVERED to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


@app.post("/event")
def publish_event(event: EventIn):
    event_id = str(uuid.uuid4())
    payload = {
        "event_id": event_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "user_id": event.user_id,
        "action": event.action,
        "metadata": event.metadata or {},
    }

    key = event.user_id.encode("utf-8")
    value = json.dumps(payload).encode("utf-8")

    producer.produce(TOPIC, key=key, value=value, callback=delivery_report)
    producer.poll(0)
    return {"status": "queued", "topic": TOPIC, "event_id": event_id}
