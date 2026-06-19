"""
Classified results listener.
Subscribes to classified-results topic and invokes handlers.
Domain logic is injected - listener is reusable.
"""

from typing import Callable, Optional
from kafka.contracts import ClassifiedResultEvent
from listeners.base import KafkaListener
from listeners.config import ListenerConfig, ConsumerConfig
import logging

logger = logging.getLogger(__name__)


class ClassifiedResultsListener(KafkaListener):
    """
    Listener for classified-results topic.
    Receives classification events and routes to handlers.

    Domain logic is injected via callbacks - keeps listener generic.
    """

    def __init__(
            self,
            on_classified_result: Optional[Callable[[ClassifiedResultEvent], None]] = None,
            consumer_config: Optional[ConsumerConfig] = None,
    ):
        """
        Initialize classified results listener.

        Args:
            on_classified_result: Callback for handling classified results
            consumer_config: Optional custom consumer config
        """
        if consumer_config is None:
            consumer_config = ListenerConfig.get_classifier_consumer_config()

        topics = ListenerConfig.get_topics_for_classified_listener()
        super().__init__(consumer_config, topics)

        self.on_classified_result = on_classified_result
        logger.info('[ClassifiedResultsListener] Initialized')

    def handle_classified_result(self, event: ClassifiedResultEvent) -> None:
        """
        Handle a classified result event.
        Invokes the injected callback with domain logic.
        """
        logger.info(
            f'[ClassifiedResultsListener] Received: '
            f'page_id={event.page_id}, category={event.category}, score={event.score}'
        )

        if self.on_classified_result:
            try:
                self.on_classified_result(event)
                logger.debug(
                    f'[ClassifiedResultsListener] Successfully processed '
                    f'result {event.result_id}'
                )
            except Exception as e:
                logger.error(
                    f'[ClassifiedResultsListener] Error processing result: {e}',
                    exc_info=True
                )
        else:
            logger.warning(
                '[ClassifiedResultsListener] No handler registered for classified results'
            )


class ClassifiedResultsListenerBuilder:
    """
    Builder for ClassifiedResultsListener.
    Provides fluent API for configuring listener.
    """

    def __init__(self):
        self.on_classified_result: Optional[Callable] = None
        self.consumer_config: Optional[ConsumerConfig] = None

    def with_classified_result_handler(
            self,
            handler: Callable[[ClassifiedResultEvent], None]
    ) -> 'ClassifiedResultsListenerBuilder':
        """Set the classified result handler."""
        self.on_classified_result = handler
        return self

    def with_consumer_config(
            self,
            config: ConsumerConfig
    ) -> 'ClassifiedResultsListenerBuilder':
        """Set custom consumer config."""
        self.consumer_config = config
        return self

    def build(self) -> ClassifiedResultsListener:
        """Build the listener."""
        return ClassifiedResultsListener(
            on_classified_result=self.on_classified_result,
            consumer_config=self.consumer_config,
        )
    