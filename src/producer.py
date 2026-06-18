from confluent_kafka import Producer
from config import BOOTSTRAP_SERVERS, TOPIC_RAW_PAGES, TOPIC_CLASSIFIED_RESULTS, TOPIC_BLOCKLIST_UPDATES

producer = Producer({'bootstrap.servers': BOOTSTRAP_SERVERS})

def delivery_report(err, msg):
    if err:
        print(f'Delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

# Publish to raw-pages
producer.produce(
    topic=TOPIC_RAW_PAGES,
    key='page-001',
    value='{"url": "https://example.com", "content": "..."}',
    callback=delivery_report
)

# Publish to classified-results
producer.produce(
    topic=TOPIC_CLASSIFIED_RESULTS,
    key='result-001',
    value='{"page_id": "page-001", "category": "news", "score": 0.97}',
    callback=delivery_report
)

# Publish to blocklist-updates
producer.produce(
    topic=TOPIC_BLOCKLIST_UPDATES,
    key='block-001',
    value='{"domain": "spam-example.com", "reason": "phishing"}',
    callback=delivery_report
)

producer.flush()