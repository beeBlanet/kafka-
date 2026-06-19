"""
Base listener class for Kafka event listeners.
Separates consumer wiring from domain decision logic.
All listeners inherit from this base.
"""

from abc import ABC, abstractmethod
from typing import Callable, Dict, Optional
from kafka import KafkaConsumer
from listeners.config import ConsumerConfig, ListenerConfig
import logging

logger = logging.getLogger(__name__)


class KafkaListener(ABC):
    """
    Base class for all Kafka event listeners.
    Handles consumer setup and event polling.
    Subclasses implement business logic in handle_* methods.
    """

    def __init__(self, consumer_config: ConsumerConfig, topics: list):
        """
        Initialize listener.

        Args:
            consumer_config: ConsumerConfig object with Kafka settings
            topics: List of topic names to subscribe to
        """
        self.consumer_config = consumer_config
        self.topics = topics
        self.consumer = KafkaConsumer(
            bootstrap_servers=consumer_config.bootstrap_servers,
            group_id=consumer_config.group_id,
            auto_offset_reset=consumer_config.auto_offset_reset,
        )
        self.running = False
        logger.info(
            f'[{self.__class__.__name__}] Initialized with topics: {topics}'
        )

    def subscribe(self) -> None:
        """Subscribe to configured topics."""
        self.consumer.subscribe_to_topics(self.topics)
        logger.info(
            f'[{self.__class__.__name__}] Subscribed to topics: {self.topics}'
        )

    def start(self) -> None:
        """Start listening to events (blocking)."""
        self.running = True
        logger.info(f'[{self.__class__.__name__}] Starting listener...')

        self.subscribe()

        try:
            while self.running:
                self.consumer.consume_with_callback(
                    raw_page_callback=self.handle_raw_page,
                    classified_result_callback=self.handle_classified_result,
                    blocklist_update_callback=self.handle_blocklist_update,
                    timeout=1.0
                )
        except KeyboardInterrupt:
            logger.info(f'[{self.__class__.__name__}] Shutting down...')
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop the listener."""
        self.running = False
        self.consumer.close()
        logger.info(f'[{self.__class__.__name__}] Stopped')

    # ========================================================================
    # Domain Logic Handlers - Subclasses Override These
    # ========================================================================

    def handle_raw_page(self, event) -> None:
        """
        Handle RawPageEvent.
        Override in subclass if this listener processes raw pages.
        """
        pass

    def handle_classified_result(self, event) -> None:
        """
        Handle ClassifiedResultEvent.
        Override in subclass if this listener processes classification results.
        """
        pass

    def handle_blocklist_update(self, event) -> None:
        """
        Handle BlocklistUpdateEvent.
        Override in subclass if this listener processes blocklist updates.
        """
        pass