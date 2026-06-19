"""
Blocklist updates listener.
Subscribes to blocklist-updates topic and invokes blocker service.
No ad hoc setup - wiring is declarative and reusable.
"""

from typing import Callable, Optional
from kafka.contracts import BlocklistUpdateEvent
from listeners.base import KafkaListener
from listeners.config import ListenerConfig, ConsumerConfig
import logging

logger = logging.getLogger(__name__)


class BlocklistUpdatesListener(KafkaListener):
    """
    Listener for blocklist-updates topic.
    Receives blocklist update events and routes to blocker service.

    Blocker logic is injected - listener stays decoupled from business logic.
    """

    def __init__(
            self,
            on_blocklist_update: Optional[Callable[[BlocklistUpdateEvent], None]] = None,
            consumer_config: Optional[ConsumerConfig] = None,
    ):
        """
        Initialize blocklist updates listener.

        Args:
            on_blocklist_update: Callback for handling blocklist updates
            consumer_config: Optional custom consumer config
        """
        if consumer_config is None:
            consumer_config = ListenerConfig.get_blocker_consumer_config()

        topics = ListenerConfig.get_topics_for_blocklist_listener()
        super().__init__(consumer_config, topics)

        self.on_blocklist_update = on_blocklist_update
        logger.info('[BlocklistUpdatesListener] Initialized')

    def handle_blocklist_update(self, event: BlocklistUpdateEvent) -> None:
        """
        Handle a blocklist update event.
        Invokes the injected callback (blocker service logic).
        """
        logger.info(
            f'[BlocklistUpdatesListener] Received: '
            f'domain={event.domain}, reason={event.reason}'
        )

        if self.on_blocklist_update:
            try:
                self.on_blocklist_update(event)
                logger.debug(
                    f'[BlocklistUpdatesListener] Successfully processed '
                    f'update {event.block_id}'
                )
            except Exception as e:
                logger.error(
                    f'[BlocklistUpdatesListener] Error processing update: {e}',
                    exc_info=True
                )
        else:
            logger.warning(
                '[BlocklistUpdatesListener] No handler registered for blocklist updates'
            )


class BlocklistUpdatesListenerBuilder:
    """
    Builder for BlocklistUpdatesListener.
    Provides fluent API for configuring listener.

    Example:
        listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(blocker.process_update)
            .build())
        listener.start()
    """

    def __init__(self):
        self.on_blocklist_update: Optional[Callable] = None
        self.consumer_config: Optional[ConsumerConfig] = None

    def with_blocklist_update_handler(
            self,
            handler: Callable[[BlocklistUpdateEvent], None]
    ) -> 'BlocklistUpdatesListenerBuilder':
        """Set the blocklist update handler (blocker service method)."""
        self.on_blocklist_update = handler
        return self

    def with_consumer_config(
            self,
            config: ConsumerConfig
    ) -> 'BlocklistUpdatesListenerBuilder':
        """Set custom consumer config."""
        self.consumer_config = config
        return self

    def build(self) -> BlocklistUpdatesListener:
        """Build the listener."""
        return BlocklistUpdatesListener(
            on_blocklist_update=self.on_blocklist_update,
            consumer_config=self.consumer_config,
        )