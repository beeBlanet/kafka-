"""
Kafka consumer configuration.
Centralizes environment-driven setup for all service consumers.
Keeps configuration separate from listener logic.
"""

import os
from dataclasses import dataclass
from typing import Dict, List
from dotenv import load_dotenv

load_dotenv()


@dataclass
class ConsumerConfig:
    """Configuration for a Kafka consumer."""
    bootstrap_servers: str
    group_id: str
    auto_offset_reset: str = 'earliest'
    max_poll_records: int = 100
    session_timeout_ms: int = 30000

    def to_dict(self) -> Dict:
        """Convert to Kafka consumer config dict."""
        return {
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': self.group_id,
            'auto.offset.reset': self.auto_offset_reset,
            'max.poll.records': self.max_poll_records,
            'session.timeout.ms': self.session_timeout_ms,
        }


class ListenerConfig:
    """
    Centralized listener configuration from environment.
    Loads consumer settings and topic subscriptions.
    """

    # Bootstrap servers
    BOOTSTRAP_SERVERS = os.getenv(
        'KAFKA_BOOTSTRAP_SERVERS',
        'localhost:9092'
    )

    # Topic names
    TOPIC_RAW_PAGES = os.getenv('KAFKA_TOPIC_RAW_PAGES', 'raw-pages')
    TOPIC_CLASSIFIED_RESULTS = os.getenv(
        'KAFKA_TOPIC_CLASSIFIED_RESULTS',
        'classified-results'
    )
    TOPIC_BLOCKLIST_UPDATES = os.getenv(
        'KAFKA_TOPIC_BLOCKLIST_UPDATES',
        'blocklist-updates'
    )

    # Consumer groups - one per listener
    CLASSIFIER_CONSUMER_GROUP = os.getenv(
        'KAFKA_CLASSIFIER_GROUP',
        'classifier-listener-group'
    )
    BLOCKER_CONSUMER_GROUP = os.getenv(
        'KAFKA_BLOCKER_GROUP',
        'blocker-listener-group'
    )
    DISCOVERY_CONSUMER_GROUP = os.getenv(
        'KAFKA_DISCOVERY_GROUP',
        'discovery-listener-group'
    )

    # Feature flags
    ENABLE_BLOCKLIST_LISTENER = os.getenv(
        'ENABLE_BLOCKLIST_LISTENER',
        'true'
    ).lower() == 'true'
    ENABLE_CLASSIFIED_LISTENER = os.getenv(
        'ENABLE_CLASSIFIED_LISTENER',
        'true'
    ).lower() == 'true'

    @staticmethod
    def get_classifier_consumer_config() -> ConsumerConfig:
        """Get config for classified-results consumer."""
        return ConsumerConfig(
            bootstrap_servers=ListenerConfig.BOOTSTRAP_SERVERS,
            group_id=ListenerConfig.CLASSIFIER_CONSUMER_GROUP,
        )

    @staticmethod
    def get_blocker_consumer_config() -> ConsumerConfig:
        """Get config for blocklist-updates consumer."""
        return ConsumerConfig(
            bootstrap_servers=ListenerConfig.BOOTSTRAP_SERVERS,
            group_id=ListenerConfig.BLOCKER_CONSUMER_GROUP,
        )

    @staticmethod
    def get_discovery_consumer_config() -> ConsumerConfig:
        """Get config for discovery consumer (all topics)."""
        return ConsumerConfig(
            bootstrap_servers=ListenerConfig.BOOTSTRAP_SERVERS,
            group_id=ListenerConfig.DISCOVERY_CONSUMER_GROUP,
        )

    @staticmethod
    def get_topics_for_classified_listener() -> List[str]:
        """Topics for classified-results listener."""
        return [ListenerConfig.TOPIC_CLASSIFIED_RESULTS]

    @staticmethod
    def get_topics_for_blocklist_listener() -> List[str]:
        """Topics for blocklist-updates listener."""
        return [ListenerConfig.TOPIC_BLOCKLIST_UPDATES]

    @staticmethod
    def get_topics_for_discovery_listener() -> List[str]:
        """Topics for discovery listener (all topics)."""
        return [
            ListenerConfig.TOPIC_RAW_PAGES,
            ListenerConfig.TOPIC_CLASSIFIED_RESULTS,
            ListenerConfig.TOPIC_BLOCKLIST_UPDATES,
        ]