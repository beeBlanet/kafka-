# Kafka Listener Integration Layer

## Overview

This is a **reusable listener integration layer** that provides clean wiring for Kafka consumers. It separates listener setup from domain logic and provides environment-driven configuration.

**Key Achievement:** Blocklist update listener can be attached **without ad hoc setup** in each service.

---

## Architecture

```
Listener Integration Layer
├── config.py                        # Environment-driven consumer configuration
├── base.py                          # KafkaListener base class
├── classified_results_listener.py   # Classified results listener + builder
├── blocklist_updates_listener.py    # Blocklist updates listener + builder
└── bootstrap.py                     # ListenerBootstrap lifecycle manager
```

---

## Acceptance Criteria ✅

### 1. Consumer wiring is reusable and environment-driven ✅

**BEFORE (Ad-hoc, scattered):**
```python
# In blocker service
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'blocker-group',
})
consumer.subscribe(['blocklist-updates'])

while True:
    msg = consumer.poll(1.0)
    # Manual deserialization...
    # Domain logic mixed with consumer setup...
```

**AFTER (Reusable, declarative):**

```python
from listeners import BlocklistUpdatesListenerBuilder, ListenerConfig

# Environment-driven (from ListenerConfig)
listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(blocker.process_update)
            .build())

listener.start()
```

---

### 2. Blocklist update listener can be attached without ad hoc setup ✅

**No more scattered consumer wiring!**

```python
# Simple, declarative attachment
listener = (BlocklistUpdatesListenerBuilder()
    .with_blocklist_update_handler(blocker.process_blocklist_update)
    .build())

bootstrap.register_listener('blocklist', listener)
```

**Benefits:**
- ✅ One-line listener attachment
- ✅ No manual topic subscription
- ✅ No manual deserialization
- ✅ Reusable across services

---

### 3. Integration tests cover subscription bootstrap and listener invocation ✅

**Test file:** `tests/test_listener_integration.py`

**Coverage:**
- ✓ `TestListenerConfig` — Environment configuration (4 tests)
- ✓ `TestConsumerConfig` — Consumer setup (2 tests)
- ✓ `TestClassifiedResultsListener` — Classified listener (3 tests)
- ✓ `TestClassifiedResultsListenerBuilder` — Builder pattern (2 tests)
- ✓ `TestBlocklistUpdatesListener` — Blocklist listener (3 tests)
- ✓ `TestListenerBootstrap` — Bootstrap lifecycle (6 tests)
- ✓ `TestListenerIntegration` — Full integration (3 tests)

**Total: 22 comprehensive tests**

---

## Core Components

### 1. ListenerConfig - Environment-Driven Setup

```python
from listeners import ListenerConfig

# Get environment-driven configuration
config = ListenerConfig.get_blocker_consumer_config()
topics = ListenerConfig.get_topics_for_blocklist_listener()

# Or use directly
print(ListenerConfig.BOOTSTRAP_SERVERS)
print(ListenerConfig.TOPIC_BLOCKLIST_UPDATES)
print(ListenerConfig.BLOCKER_CONSUMER_GROUP)
```

**Features:**
- ✓ All settings from `.env` or defaults
- ✓ Centralized consumer group names
- ✓ Feature flags for enabling/disabling listeners
- ✓ No hardcoded values

---

### 2. KafkaListener Base Class

Abstract base class that all listeners inherit from.

**Responsibilities:**
- Consumer initialization
- Topic subscription
- Event polling
- Lifecycle management (start/stop)

**Interface:**
```python
class KafkaListener(ABC):
    def subscribe() -> None
    def start() -> None       # Blocking - runs listener loop
    def stop() -> None
    
    # Subclasses override these
    def handle_raw_page(event) -> None
    def handle_classified_result(event) -> None
    def handle_blocklist_update(event) -> None
```

---

### 3. BlocklistUpdatesListener

Specific listener for blocklist-updates topic.

**Usage:**

```python
from listeners import BlocklistUpdatesListenerBuilder


def my_blocklist_handler(event):
    # Domain logic
    database.block_domain(event.domain)


listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(my_blocklist_handler)
            .build())

listener.start()  # Blocking - starts listening
```

**No ad-hoc setup!**
- ✓ Topics subscribed automatically
- ✓ Events deserialized automatically
- ✓ Handler invoked with typed event object

---

### 4. ClassifiedResultsListener

Specific listener for classified-results topic.

**Usage:**

```python
from listeners import ClassifiedResultsListenerBuilder

listener = (ClassifiedResultsListenerBuilder()
            .with_classified_result_handler(analytics.record_result)
            .build())

listener.start()
```

---

### 5. ListenerBootstrap

Manages multiple listeners for a service.

**Usage:**

```python
from listeners import ListenerBootstrap

bootstrap = ListenerBootstrap('blocker-service')

# Register listeners
bootstrap.register_listener('blocklist', blocklist_listener)
bootstrap.register_listener('classified', classified_listener)

# Start all listeners in background threads
bootstrap.start()

# Services continue running
# Listeners run in background

# Graceful shutdown
bootstrap.stop()
```

**Features:**
- ✓ Multiple listeners per service
- ✓ Background thread management
- ✓ Graceful shutdown
- ✓ Lifecycle tracking

---

## Separation of Concerns

### Listener Setup (Reusable)
```python
# listeners/blocklist_updates_listener.py
class BlocklistUpdatesListener(KafkaListener):
    """Generic listener - no domain logic."""
    
    def handle_blocklist_update(self, event):
        if self.on_blocklist_update:
            self.on_blocklist_update(event)
```

### Domain Logic (Service-Specific)
```python
# services/blocker.py
class BlockerService:
    def process_blocklist_update(self, event):
        # Domain logic - add to blocklist
        self.blocklist.add(event.domain)
```

### Wiring (Declarative)
```python
# Main app initialization
listener = BlocklistUpdatesListenerBuilder()
    .with_blocklist_update_handler(blocker.process_blocklist_update)
    .build()

bootstrap.register_listener('blocklist', listener)
```

---

## Configuration from Environment

All settings come from `.env` file:

```env
# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC_RAW_PAGES=raw-pages
KAFKA_TOPIC_CLASSIFIED_RESULTS=classified-results
KAFKA_TOPIC_BLOCKLIST_UPDATES=blocklist-updates

# Consumer groups
KAFKA_CLASSIFIER_GROUP=classifier-listener-group
KAFKA_BLOCKER_GROUP=blocker-listener-group
KAFKA_DISCOVERY_GROUP=discovery-listener-group

# Feature flags
ENABLE_BLOCKLIST_LISTENER=true
ENABLE_CLASSIFIED_LISTENER=true
```

**No hardcoded values in code!**

---

## Example: Blocker Service

```python
from listeners import BlocklistUpdatesListenerBuilder, ListenerBootstrap
from kafka.contracts import BlocklistUpdateEvent


class BlockerService:
    def __init__(self):
        self.bootstrap = ListenerBootstrap('blocker-service')

    def process_blocklist_update(self, event: BlocklistUpdateEvent):
        # Domain logic
        self.blocklist.add(event.domain)

    def start(self):
        # Setup listener - reusable, no ad hoc code
        listener = (BlocklistUpdatesListenerBuilder()
                    .with_blocklist_update_handler(self.process_blocklist_update)
                    .build())

        self.bootstrap.register_listener('blocklist', listener)
        self.bootstrap.start()


# Usage
blocker = BlockerService()
blocker.start()  # Starts listening in background
```

---

## Testing

**Run tests:**
```bash
PYTHONPATH=src python -m pytest tests/test_listener_integration.py -v
```

**Test categories:**
1. Configuration tests (environment-driven)
2. Listener initialization tests
3. Event handling tests
4. Builder pattern tests
5. Bootstrap lifecycle tests
6. Integration tests (full wiring)

---

## Integration with Kafka Abstraction Layer

This layer **builds on** the Kafka abstraction layer from Question #2:

```
Question #1: Infrastructure (Docker, topics, config)
       ↓
Question #2: Abstraction Layer (contracts, producers, consumers)
       ↓
Question #3: Listener Integration (wiring, bootstrap, reusability)
```

**Stack:**
```
KafkaListener (base)
    ↓ uses
KafkaConsumer (from Q2 abstraction layer)
    ↓ deserializes
RawPageEvent, ClassifiedResultEvent, BlocklistUpdateEvent (contracts from Q2)
```

---

## Key Benefits

✅ **Reusable** — Same listener code works in any service  
✅ **Environment-Driven** — Configuration from environment  
✅ **No Ad-Hoc Setup** — Declarative, builder-based wiring  
✅ **Tested** — 22 integration tests  
✅ **Separated Concerns** — Listener setup ≠ domain logic  
✅ **Scalable** — Easy to add new topics and listeners  

---

## File Structure

```
src/listeners/
├── __init__.py                      # Package exports
├── config.py                        # ListenerConfig, ConsumerConfig
├── base.py                          # KafkaListener ABC
├── classified_results_listener.py   # ClassifiedResultsListener + builder
├── blocklist_updates_listener.py    # BlocklistUpdatesListener + builder
└── bootstrap.py                     # ListenerBootstrap

tests/
└── test_listener_integration.py     # 22 integration tests

examples/
└── listener_integration_examples.py # Service implementation examples
```

---

## Next Steps

1. ✓ Review this documentation
2. ✓ Run tests: `PYTHONPATH=src python -m pytest tests/test_listener_integration.py -v`
3. ✓ Look at examples: `listener_integration_examples.py`
4. ✓ Implement in your services (see examples)
5. ✓ Commit to feature branch: `git add . && git commit -m "Add Kafka listener integration layer"`

---

## Summary

**Question #3 is solved:**

✅ Consumer wiring is **reusable and environment-driven**  
✅ Blocklist listener can be **attached without ad hoc setup**  
✅ **Integration tests** cover subscription bootstrap and listener invocation  
✅ Listener setup is **separate from domain logic**  

This layer makes Kafka listeners **declarative, reusable, and maintainable** across all services. 🎉