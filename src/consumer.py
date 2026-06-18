from confluent_kafka import Consumer
from config import BOOTSTRAP_SERVERS, TOPIC_RAW_PAGES, TOPIC_CLASSIFIED_RESULTS, TOPIC_BLOCKLIST_UPDATES, CONSUMER_GROUP

consumer = Consumer({
    'bootstrap.servers': BOOTSTRAP_SERVERS,
    'group.id': CONSUMER_GROUP,
    'auto.offset.reset': 'earliest'
})

# Subscribe to all project topics
consumer.subscribe([
    TOPIC_RAW_PAGES,
    TOPIC_CLASSIFIED_RESULTS,
    TOPIC_BLOCKLIST_UPDATES,
])

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f'Consumer error: {msg.error()}')
        else:
            print(f'[{msg.topic()}] {msg.value().decode("utf-8")}')
finally:
    consumer.close()