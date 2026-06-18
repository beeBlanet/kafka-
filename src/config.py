import os
from dotenv import load_dotenv

load_dotenv()

# Broker
BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Topics — all services import from here, never hardcode topic strings
TOPIC_RAW_PAGES: str         = os.getenv("KAFKA_TOPIC_RAW_PAGES",          "raw-pages")
TOPIC_CLASSIFIED_RESULTS: str = os.getenv("KAFKA_TOPIC_CLASSIFIED_RESULTS", "classified-results")
TOPIC_BLOCKLIST_UPDATES: str  = os.getenv("KAFKA_TOPIC_BLOCKLIST_UPDATES",  "blocklist-updates")

# Consumer group
CONSUMER_GROUP: str = os.getenv("KAFKA_CONSUMER_GROUP", "blanet-consumer-group")