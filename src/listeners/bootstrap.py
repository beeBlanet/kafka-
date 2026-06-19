"""
Listener manager/bootstrap.
Initializes and manages all Kafka listeners for a service.
Provides clean API for service startup.
"""

from typing import Dict, List, Optional
from threading import Thread
import logging

logger = logging.getLogger(__name__)


class ListenerBootstrap:
    """
    Bootstrap manager for Kafka listeners.
    Handles initialization and lifecycle of multiple listeners.

    Keeps listener setup separate from domain logic.
    """

    def __init__(self, service_name: str):
        """
        Initialize listener bootstrap.

        Args:
            service_name: Name of the service (for logging)
        """
        self.service_name = service_name
        self.listeners: Dict[str, any] = {}
        self.threads: Dict[str, Thread] = {}
        self.running = False
        logger.info(f'[{service_name}] ListenerBootstrap initialized')

    def register_listener(self, name: str, listener) -> 'ListenerBootstrap':
        """
        Register a listener to be started.

        Args:
            name: Unique name for the listener
            listener: KafkaListener instance

        Returns:
            Self for method chaining
        """
        if name in self.listeners:
            raise ValueError(f'Listener "{name}" already registered')

        self.listeners[name] = listener
        logger.info(f'[{self.service_name}] Registered listener: {name}')
        return self

    def start(self) -> None:
        """
        Start all registered listeners in background threads.
        Non-blocking - listeners run in separate threads.
        """
        if self.running:
            logger.warning(f'[{self.service_name}] Listeners already running')
            return

        self.running = True
        logger.info(f'[{self.service_name}] Starting {len(self.listeners)} listeners...')

        for name, listener in self.listeners.items():
            thread = Thread(target=listener.start, daemon=True, name=f'{name}-thread')
            thread.start()
            self.threads[name] = thread
            logger.info(f'[{self.service_name}] Started listener thread: {name}')

    def stop(self) -> None:
        """Stop all listeners and wait for threads to finish."""
        if not self.running:
            logger.warning(f'[{self.service_name}] Listeners not running')
            return

        self.running = False
        logger.info(f'[{self.service_name}] Stopping listeners...')

        for name, listener in self.listeners.items():
            listener.stop()
            logger.debug(f'[{self.service_name}] Stopped listener: {name}')

        for name, thread in self.threads.items():
            thread.join(timeout=5)
            logger.debug(f'[{self.service_name}] Joined thread: {name}')

        logger.info(f'[{self.service_name}] All listeners stopped')

    def is_running(self) -> bool:
        """Check if listeners are running."""
        return self.running

    def get_listener(self, name: str):
        """Get a specific listener by name."""
        return self.listeners.get(name)

    def list_listeners(self) -> List[str]:
        """Get list of registered listener names."""
        return list(self.listeners.keys())

    def __repr__(self) -> str:
        listeners_str = ', '.join(self.list_listeners())
        return (
            f'ListenerBootstrap('
            f'service={self.service_name}, '
            f'listeners=[{listeners_str}], '
            f'running={self.running})'
        )