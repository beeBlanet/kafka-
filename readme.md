# Set up Kafka infrastructure and topic configuration

## Background

Kafka infrastructure and topic configuration are not yet represented in the backend issue tracker. This issue tracks the work to provision Kafka for local and team development and establish the initial topic set.

## Scope

- [x] Provision Kafka for local and team development
- [x] Define and document the initial topic set
- [x] Configure `raw-pages`, `classified-results`, and `blocklist-updates` topics
- [x] Add environment variables and local run guidance

## Acceptance criteria

- [x] Local Kafka setup is documented and reproducible
- [x] Required topics are created consistently
- [x] Topic names are aligned with shared service configuration

---

## Solution

### Prerequisites

| Tool | Minimum version | Purpose |
|---|---|---|
| Docker | 20.10+ | Container runtime |
| Docker Compose | 2.0+ | Multi-container orchestration |
| PyCharm IDE | 2026.1 | IDE |
| Python | 3.14.5 | Main language |
| Kafka (Confluent Platform) | 7.8.3 | Message broker |

---

### Step 1 — Create your work folder

```
Kafka-docker/
├── docker-compose.yaml
├── .env
└── src/
    ├── config.py
    ├── producer.py
    └── consumer.py
```

---

### Step 2 — Verify Docker is running

```bash
docker --version
docker compose version
```

---

### Step 3 — Create `docker-compose.yaml`

Create a file named `docker-compose.yaml` in your `Kafka-docker/` folder with the following content:

```yaml
version: '3.8'

services:
  kafka:
    image: confluentinc/cp-kafka:7.8.3        # official Confluent Kafka image, pinned to v7.8.3
    container_name: kafka                      # named so other services can reference it
    ports:
      - "9092:9092"                            # expose client port to local machine
    environment:
      KAFKA_KRAFT_MODE: 'true'                 # Kafka Raft mode — no ZooKeeper needed
      CLUSTER_ID: '1L6g7nGhU-eAKfL--beeBlanet'
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller   # single node acts as both broker and controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1   # dev only — use 3 in production
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LOG_DIRS: /tmp/kraft-combined-logs
    volumes:
      - kafka_kraft:/var/lib/kafka/data        # persist data across container restarts

volumes:
  kafka_kraft:
```

---

### Step 4 — Start Kafka

```bash
docker compose up -d
```

Confirm the container is running:

```bash
docker ps | grep kafka
```
---

### Step 5 — Install the Python dependency

```bash
pip3 install confluent-kafka
```

---

### Step 6 — Create the required topics

Run these commands to create all three topics inside the running Kafka container:

```bash
# raw-pages
docker exec -it Blanet-kafka kafka-topics \
  --create --topic raw-pages \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# classified-results
docker exec -it Blanet-kafka kafka-topics \
  --create --topic classified-results \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# blocklist-updates
docker exec -it Blanet-kafka kafka-topics \
  --create --topic blocklist-updates \
  --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1
```

---

### Step 7 — Verify topics

List all topics to confirm they were created:

```bash
docker exec -it Blanet-kafka kafka-topics --list --bootstrap-server localhost:9092
```

Inspect a specific topic's partitions:

```bash
docker exec -it Blanet-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe --topic raw-pages
```

Same for other topics
```bash
docker exec -it Blanet-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --describe --topic blocklist-updates
```
---

### Step 8 — Environment variables

Create a `.env` file in your project root:

```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```
Check env file for full details.

---

### Step 9 — Centralize topic names in `config.py`

Create `src/config.py` to give every service a single source of truth for topic names and broker settings. 
This satisfies the acceptance criterion that topic names are aligned with shared service configuration — no service hardcodes a string like `"raw-pages"` directly.

```python
import os
from dotenv import load_dotenv

load_dotenv()
```
Check configuration file. 

Install `python-dotenv` so `config.py` can load the `.env` file:

```bash
pip3 install python-dotenv
```

---

### Step 10 — Python usage examples

**Producer** — publish a message to `raw-pages`:

```python
from confluent_kafka import Producer
```
Check producer.py code file. 

**Consumer** — read events from all three topics:

```python
from confluent_kafka import Consumer
```
Check consumer.py code file. 

Replay all events from the beginning using the CLI (use the actual topic names, not placeholder names):

Blanet-kafka - Is the file name 

```bash
# raw-pages
docker exec -it Blanet-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw-pages --from-beginning

# classified-results
docker exec -it Blanet-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic classified-results --from-beginning

# blocklist-updates
docker exec -it Blanet-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic blocklist-updates --from-beginning
```

---

## Topics reference

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `raw-pages` | 3 | 1 (dev) | Ingest raw crawled page data |
| `classified-results` | 3 | 1 (dev) | Output of classification pipeline |
| `blocklist-updates` | 1 | 1 (dev) | Propagate blocklist changes across services |

> ⚠️ **Production warning:** `replication-factor 1` means there is no redundancy — if the broker goes down, data is lost. For production, deploy 3 broker nodes and set `--replication-factor 3` and `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3` in your `docker-compose.yaml`.

---

## Metadata
- **Labels:** `infrastructure`, `kafka`, `backend`
