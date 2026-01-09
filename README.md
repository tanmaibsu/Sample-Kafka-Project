# Tiny Kafka App (Python)

## Project Description

This project demonstrates a **minimal, event-driven system using Apache Kafka and Python**. 
It shows how independent services communicate asynchronously through a message broker rather than direct API calls.

### Architecture

```
Client (curl / browser)
        |
        v
 FastAPI Producer  --->  Kafka Topic (events.v1)  --->  Consumer Worker
        |                                           |
   HTTP REST API                             Business Logic / Processing
```

### What this project demonstrates

- **Event-driven design**
  - Producers publish immutable events to Kafka.
  - Consumers independently process events at their own speed.

- **Loose coupling**
  - Producer and consumer do not know about each other.
  - They only agree on the event schema and topic.

- **Scalable consumption**
  - Multiple consumer instances can run in the same consumer group.
  - Kafka automatically balances partitions across consumers.

- **Reliable processing**
  - Offsets are committed only after successful processing.
  - Prevents message loss during crashes or restarts.

- **Realistic stack**
  - Docker Compose for local Kafka infrastructure.
  - FastAPI for service development.
  - Confluent Kafka client for high-performance messaging.

### Example use cases

- Log ingestion pipeline
- Event-driven microservices
- Background job processing
- Streaming analytics prototypes
- Messaging backbone for distributed systems research

This project is intentionally small so you can understand the full lifecycle of a Kafka message:
**produce → broker → consume → commit**.

A tiny but real Kafka-based software:

- **Producer API** (FastAPI): accepts HTTP requests and publishes JSON events to Kafka
- **Consumer Worker**: consumes events and processes them (prints), committing offsets after success
- **Kafka + Zookeeper**: runs locally via Docker Compose

## 1) Prerequisites

- Docker + Docker Compose
- Python 3.10+

## 2) Start Kafka

From the project root:

```bash
docker compose up -d
docker compose ps
```

Kafka will be available at:

- Host apps: `localhost:9092`
- Docker-network apps: `kafka:29092`

## 3) Create and activate virtualenvs

### Producer

```bash
cd producer
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Consumer

```bash
cd ../consumer
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 4) Run the consumer

In one terminal:

```bash
cd consumer
source .venv/bin/activate
python worker.py
```

## 5) Run the producer API

In another terminal:

```bash
cd producer
source .venv/bin/activate
uvicorn app:app --reload --port 8000
```

## 6) Publish an event

```bash
curl -X POST http://127.0.0.1:8000/event \
  -H "Content-Type: application/json" \
  -d '{"user_id":"u123","action":"signup","metadata":{"plan":"free"}}'
```

You should see the consumer print the processed event.

## 7) Notes / knobs

Environment variables:

- `KAFKA_BOOTSTRAP` (default: `localhost:9092`)
- `KAFKA_TOPIC` (default: `events.v1`)
- `KAFKA_GROUP_ID` (consumer only, default: `tiny-consumer-v1`)

Example:

```bash
KAFKA_TOPIC=events.v1 KAFKA_GROUP_ID=my-group python worker.py
```

## 8) Shutdown

```bash
docker compose down
```

## Troubleshooting

- If you run Python apps **inside** Docker later, change bootstrap to `kafka:29092`.
- If you don't see old messages, you may be using the same consumer group and already committed offsets.
  Try `KAFKA_GROUP_ID=tiny-consumer-v1-2` to read from the beginning.
