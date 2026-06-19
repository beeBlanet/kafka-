"""
Kafka consumer helper layer.
Services use KafkaConsumer methods to safely deserialize events.
"""

from confluent_kafka import Consumer
from config import BOOTSTRAP_SERVERS, TOPIC_RAW_PAGES, TOPIC_CLASSIFIED_RESULTS, TOPIC_BLOCKLIST_UPDATES, CONSUMER_GROUP
from kafka.contracts import RawPageEvent, ClassifiedResultEvent, BlocklistUpdateEvent
from typing import Callable, Optional, List
import json


class KafkaConsumer:
    """
    Shared consumer helper for all services.
    Encapsulates topic subscription logic and deserialization.
    """

    def __init__(
            self,
            bootstrap_servers: str = BOOTSTRAP_SERVERS,
            group_id: str = CONSUMER_GROUP,
            auto_offset_reset: str = 'earliest'
    ):
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': auto_offset_reset
        })

    def subscribe_all(self) -> None:
        """Subscribe to all project topics."""
        self.consumer.subscribe([
            TOPIC_RAW_PAGES,
            TOPIC_CLASSIFIED_RESULTS,
            TOPIC_BLOCKLIST_UPDATES,
        ])

    def subscribe_to_topics(self, topics: List[str]) -> None:
        """Subscribe to specific topics."""
        self.consumer.subscribe(topics)

    def poll_and_deserialize(self, timeout: float = 1.0) -> Optional[tuple]:
        """
        Poll for message and deserialize based on topic.

        Returns:
            Tuple of (topic, event_object) or None if no message
        """
        msg = self.consumer.poll(timeout=timeout)

        if msg is None:
            return None

        if msg.error():
            print(f'Consumer error: {msg.error()}')
            return None

        topic = msg.topic()
        value = msg.value().decode('utf-8')

        # Deserialize based on topic
        try:
            if topic == TOPIC_RAW_PAGES:
                event = RawPageEvent.from_json(value)
            elif topic == TOPIC_CLASSIFIED_RESULTS:
                event = ClassifiedResultEvent.from_json(value)
            elif topic == TOPIC_BLOCKLIST_UPDATES:
                event = BlocklistUpdateEvent.from_json(value)
            else:
                print(f'Unknown topic: {topic}')
                return None

            return (topic, event)
        except json.JSONDecodeError as e:
            print(f'Failed to deserialize message from {topic}: {e}')
            return None

    def consume_with_callback(
            self,
            raw_page_callback: Optional[Callable[[RawPageEvent], None]] = None,
            classified_result_callback: Optional[Callable[[ClassifiedResultEvent], None]] = None,
            blocklist_update_callback: Optional[Callable[[BlocklistUpdateEvent], None]] = None,
            timeout: float = 1.0
    ) -> None:
        """
        Poll and invoke topic-specific callbacks.

        Args:
            raw_page_callback: Called when RawPageEvent is received
            classified_result_callback: Called when ClassifiedResultEvent is received
            blocklist_update_callback: Called when BlocklistUpdateEvent is received
            timeout: Poll timeout in seconds
        """
        result = self.poll_and_deserialize(timeout)

        if result is None:
            return

        topic, event = result

        if topic == TOPIC_RAW_PAGES and raw_page_callback:
            raw_page_callback(event)
        elif topic == TOPIC_CLASSIFIED_RESULTS and classified_result_callback:
            classified_result_callback(event)
        elif topic == TOPIC_BLOCKLIST_UPDATES and blocklist_update_callback:
            blocklist_update_callback(event)

    def close(self) -> None:
        """Close the consumer."""
        self.consumer.close()