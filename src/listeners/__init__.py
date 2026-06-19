"""
Kafka listeners integration layer.
Provides reusable listener wiring for classified-results and blocklist-updates.
Keeps listener setup separate from domain logic.
"""

from listeners.config import ListenerConfig, ConsumerConfig
from listeners.base import KafkaListener
from listeners.classified_results_listener import (
    ClassifiedResultsListener,
    ClassifiedResultsListenerBuilder,
)
from listeners.blocklist_updates_listener import (
    BlocklistUpdatesListener,
    BlocklistUpdatesListenerBuilder,
)
from listeners.bootstrap import ListenerBootstrap

__all__ = [
    'ListenerConfig',
    'ConsumerConfig',
    'KafkaListener',
    'ClassifiedResultsListener',
    'ClassifiedResultsListenerBuilder',
    'BlocklistUpdatesListener',
    'BlocklistUpdatesListenerBuilder',
    'ListenerBootstrap',
]