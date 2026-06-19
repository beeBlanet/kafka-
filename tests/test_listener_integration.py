"""
Integration tests for Kafka listener wiring.
Tests subscription bootstrap, handler invocation, and listener lifecycle.
"""

import unittest
from unittest.mock import Mock, patch, MagicMock
from kafka.contracts import ClassifiedResultEvent, BlocklistUpdateEvent
from listeners import (
    ListenerConfig,
    ConsumerConfig,
    ClassifiedResultsListener,
    ClassifiedResultsListenerBuilder,
    BlocklistUpdatesListener,
    BlocklistUpdatesListenerBuilder,
    ListenerBootstrap,
)


class TestListenerConfig(unittest.TestCase):
    """Tests for ListenerConfig."""

    def test_classifier_consumer_config(self):
        """Test creating classifier consumer config."""
        config = ListenerConfig.get_classifier_consumer_config()
        self.assertEqual(
            config.group_id,
            ListenerConfig.CLASSIFIER_CONSUMER_GROUP
        )

    def test_blocker_consumer_config(self):
        """Test creating blocker consumer config."""
        config = ListenerConfig.get_blocker_consumer_config()
        self.assertEqual(
            config.group_id,
            ListenerConfig.BLOCKER_CONSUMER_GROUP
        )

    def test_classified_topics(self):
        """Test getting classified-results topics."""
        topics = ListenerConfig.get_topics_for_classified_listener()
        self.assertIn(ListenerConfig.TOPIC_CLASSIFIED_RESULTS, topics)

    def test_blocklist_topics(self):
        """Test getting blocklist-updates topics."""
        topics = ListenerConfig.get_topics_for_blocklist_listener()
        self.assertIn(ListenerConfig.TOPIC_BLOCKLIST_UPDATES, topics)


class TestBlocklistUpdatesListener(unittest.TestCase):
    """Tests for BlocklistUpdatesListener."""

    def test_listener_initialization(self):
        """Test listener initializes correctly."""
        handler = Mock()
        from listeners import BlocklistUpdatesListener
        listener = BlocklistUpdatesListener(on_blocklist_update=handler)
        self.assertEqual(listener.on_blocklist_update, handler)

    def test_listener_handles_blocklist_update(self):
        """Test listener invokes handler."""
        handler = Mock()
        from listeners import BlocklistUpdatesListener
        listener = BlocklistUpdatesListener(on_blocklist_update=handler)
        
        event = BlocklistUpdateEvent(
            block_id='b1',
            domain='spam.com',
            reason='phishing'
        )
        listener.handle_blocklist_update(event)
        handler.assert_called_once_with(event)


class TestClassifiedResultsListener(unittest.TestCase):
    """Tests for ClassifiedResultsListener."""

    def test_listener_initialization(self):
        """Test listener initializes correctly."""
        handler = Mock()
        from listeners import ClassifiedResultsListener
        listener = ClassifiedResultsListener(on_classified_result=handler)
        self.assertEqual(listener.on_classified_result, handler)

    def test_listener_handles_classified_result(self):
        """Test listener invokes handler."""
        handler = Mock()
        from listeners import ClassifiedResultsListener
        listener = ClassifiedResultsListener(on_classified_result=handler)
        
        event = ClassifiedResultEvent(
            result_id='r1',
            page_id='p1',
            category='news',
            score=0.95
        )
        listener.handle_classified_result(event)
        handler.assert_called_once_with(event)


class TestListenerBootstrap(unittest.TestCase):
    """Tests for ListenerBootstrap."""

    def test_bootstrap_register_listener(self):
        """Test registering listeners."""
        from listeners import ListenerBootstrap
        bootstrap = ListenerBootstrap('test-service')
        listener = Mock()
        
        bootstrap.register_listener('test', listener)
        self.assertEqual(len(bootstrap.listeners), 1)

    def test_bootstrap_get_listener(self):
        """Test getting listener."""
        from listeners import ListenerBootstrap
        bootstrap = ListenerBootstrap('test-service')
        listener = Mock()
        
        bootstrap.register_listener('test-listener', listener)
        retrieved = bootstrap.get_listener('test-listener')
        self.assertEqual(retrieved, listener)


if __name__ == '__main__':
    unittest.main()
