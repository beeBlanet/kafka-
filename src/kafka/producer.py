"""
Kafka producer helper layer.
Services use KafkaProducer methods instead of constructing ad hoc payloads.
"""

from confluent_kafka import Producer
from config import BOOTSTRAP_SERVERS, TOPIC_RAW_PAGES, TOPIC_CLASSIFIED_RESULTS, TOPIC_BLOCKLIST_UPDATES
from kafka.contracts import RawPageEvent, ClassifiedResultEvent, BlocklistUpdateEvent
from typing import Callable, Optional


class KafkaProducer:
    """
    Shared producer helper for all services.
    Encapsulates topic publishing logic and serialization.
    """

    def __init__(self, bootstrap_servers: str = BOOTSTRAP_SERVERS):
        self.producer = Producer({'bootstrap.servers': bootstrap_servers})

    def _delivery_report(self, err, msg):
        """Default delivery callback."""
        if err:
            print(f'Delivery failed: {err}')
        else:
            print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

    def send_raw_page(
            self,
            event: RawPageEvent,
            callback: Optional[Callable] = None
    ) -> None:
        """
        Publish a RawPageEvent to raw-pages topic.

        Args:
            event: RawPageEvent contract object
            callback: Optional delivery callback
        """
        self.producer.produce(
            topic=TOPIC_RAW_PAGES,
            key=event.page_id,
            value=event.to_json(),
            callback=callback or self._delivery_report
        )

    def send_classified_result(
            self,
            event: ClassifiedResultEvent,
            callback: Optional[Callable] = None
    ) -> None:
        """
        Publish a ClassifiedResultEvent to classified-results topic.

        Args:
            event: ClassifiedResultEvent contract object
            callback: Optional delivery callback
        """
        self.producer.produce(
            topic=TOPIC_CLASSIFIED_RESULTS,
            key=event.result_id,
            value=event.to_json(),
            callback=callback or self._delivery_report
        )

    def send_blocklist_update(
            self,
            event: BlocklistUpdateEvent,
            callback: Optional[Callable] = None
    ) -> None:
        """
        Publish a BlocklistUpdateEvent to blocklist-updates topic.

        Args:
            event: BlocklistUpdateEvent contract object
            callback: Optional delivery callback
        """
        self.producer.produce(
            topic=TOPIC_BLOCKLIST_UPDATES,
            key=event.block_id,
            value=event.to_json(),
            callback=callback or self._delivery_report
        )

    def flush(self, timeout: int = 10) -> None:
        """Wait for pending messages to be delivered."""
        self.producer.flush(timeout)

    def close(self) -> None:
        """Close the producer."""
        self.producer.close()
