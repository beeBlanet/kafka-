"""
Kafka abstraction layer package.
Provides producer, consumer, and event contract helpers for all services.
"""

from kafka.contracts import (
    RawPageEvent,
    ClassifiedResultEvent,
    BlocklistUpdateEvent,
)
from kafka.producer import KafkaProducer
from kafka.consumer import KafkaConsumer

__all__ = [
    'RawPageEvent',
    'ClassifiedResultEvent',
    'BlocklistUpdateEvent',
    'KafkaProducer',
    'KafkaConsumer',
]