import json
import os
import signal
from confluent_kafka import Consumer, KafkaException

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events.v1")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "tiny-consumer-v1")

running = True


def handle_sig(sig, frame):
    global running
    running = False


signal.signal(signal.SIGINT, handle_sig)
signal.signal(signal.SIGTERM, handle_sig)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

consumer.subscribe([TOPIC])

print(f"Consumer started. topic={TOPIC} group={GROUP_ID} bootstrap={BOOTSTRAP}")

try:
    while running:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())

        key = msg.key().decode("utf-8") if msg.key() else None
        event = json.loads(msg.value().decode("utf-8"))

        # Business logic (replace with DB writes, API calls, etc.)
        print(f"[PROCESS] key={key} event_id={event['event_id']} action={event['action']} user={event['user_id']}")

        # Commit AFTER successful processing
        consumer.commit(message=msg, asynchronous=False)

finally:
    consumer.close()
    print("Consumer stopped.")
