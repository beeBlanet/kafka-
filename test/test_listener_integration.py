"""
Integration tests for Kafka listener wiring.
Tests subscription bootstrap, handler invocation, and listener lifecycle.
"""

import unittest
from unittest.mock import Mock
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
        self.assertEqual(
            config.bootstrap_servers,
            ListenerConfig.BOOTSTRAP_SERVERS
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
        self.assertEqual(len(topics), 1)

    def test_blocklist_topics(self):
        """Test getting blocklist-updates topics."""
        topics = ListenerConfig.get_topics_for_blocklist_listener()

        self.assertIn(ListenerConfig.TOPIC_BLOCKLIST_UPDATES, topics)
        self.assertEqual(len(topics), 1)

    def test_discovery_topics(self):
        """Test getting all topics for discovery."""
        topics = ListenerConfig.get_topics_for_discovery_listener()

        self.assertEqual(len(topics), 3)
        self.assertIn(ListenerConfig.TOPIC_RAW_PAGES, topics)
        self.assertIn(ListenerConfig.TOPIC_CLASSIFIED_RESULTS, topics)
        self.assertIn(ListenerConfig.TOPIC_BLOCKLIST_UPDATES, topics)


class TestConsumerConfig(unittest.TestCase):
    """Tests for ConsumerConfig."""

    def test_consumer_config_to_dict(self):
        """Test converting ConsumerConfig to Kafka dict."""
        config = ConsumerConfig(
            bootstrap_servers='localhost:9092',
            group_id='test-group',
            auto_offset_reset='earliest'
        )

        kafka_dict = config.to_dict()

        self.assertEqual(kafka_dict['bootstrap.servers'], 'localhost:9092')
        self.assertEqual(kafka_dict['group.id'], 'test-group')
        self.assertEqual(kafka_dict['auto.offset.reset'], 'earliest')

    def test_consumer_config_defaults(self):
        """Test ConsumerConfig default values."""
        config = ConsumerConfig(
            bootstrap_servers='localhost:9092',
            group_id='test-group'
        )

        self.assertEqual(config.auto_offset_reset, 'earliest')
        self.assertEqual(config.max_poll_records, 100)
        self.assertEqual(config.session_timeout_ms, 30000)


class TestClassifiedResultsListener(unittest.TestCase):
    """Tests for ClassifiedResultsListener."""

    def test_listener_initialization(self):
        """Test listener initializes with correct topics."""
        handler = Mock()
        listener = ClassifiedResultsListener(on_classified_result=handler)

        self.assertEqual(
            listener.topics,
            [ListenerConfig.TOPIC_CLASSIFIED_RESULTS]
        )
        self.assertEqual(listener.on_classified_result, handler)

    def test_listener_handles_classified_result(self):
        """Test listener invokes handler with classified result."""
        handler = Mock()
        listener = ClassifiedResultsListener(on_classified_result=handler)

        event = ClassifiedResultEvent(
            result_id='r1',
            page_id='p1',
            category='news',
            score=0.95
        )

        listener.handle_classified_result(event)

        handler.assert_called_once_with(event)

    def test_listener_handles_missing_handler(self):
        """Test listener gracefully handles missing handler."""
        listener = ClassifiedResultsListener(on_classified_result=None)

        event = ClassifiedResultEvent(
            result_id='r1',
            page_id='p1',
            category='news',
            score=0.95
        )

        # Should not raise
        listener.handle_classified_result(event)

    def test_listener_handles_exception_in_handler(self):
        """Test listener catches exceptions from handler."""
        def failing_handler(event):
            raise ValueError('Handler error')

        listener = ClassifiedResultsListener(on_classified_result=failing_handler)

        event = ClassifiedResultEvent(
            result_id='r1',
            page_id='p1',
            category='news',
            score=0.95
        )

        # Should not raise
        listener.handle_classified_result(event)


class TestClassifiedResultsListenerBuilder(unittest.TestCase):
    """Tests for ClassifiedResultsListenerBuilder."""

    def test_builder_fluent_api(self):
        """Test builder uses fluent API."""
        handler = Mock()
        config = ConsumerConfig(
            bootstrap_servers='localhost:9092',
            group_id='test-group'
        )

        listener = (ClassifiedResultsListenerBuilder()
            .with_classified_result_handler(handler)
            .with_consumer_config(config)
            .build())

        self.assertEqual(listener.on_classified_result, handler)
        self.assertEqual(listener.consumer_config, config)

    def test_builder_builds_listener(self):
        """Test builder creates valid listener."""
        handler = Mock()
        listener = (ClassifiedResultsListenerBuilder()
            .with_classified_result_handler(handler)
            .build())

        self.assertIsInstance(listener, ClassifiedResultsListener)
        self.assertEqual(listener.on_classified_result, handler)


class TestBlocklistUpdatesListener(unittest.TestCase):
    """Tests for BlocklistUpdatesListener."""

    def test_listener_initialization(self):
        """Test listener initializes with correct topics."""
        handler = Mock()
        listener = BlocklistUpdatesListener(on_blocklist_update=handler)

        self.assertEqual(
            listener.topics,
            [ListenerConfig.TOPIC_BLOCKLIST_UPDATES]
        )
        self.assertEqual(listener.on_blocklist_update, handler)

    def test_listener_handles_blocklist_update(self):
        """Test listener invokes handler with blocklist update."""
        handler = Mock()
        listener = BlocklistUpdatesListener(on_blocklist_update=handler)

        event = BlocklistUpdateEvent(
            block_id='b1',
            domain='spam.com',
            reason='phishing'
        )

        listener.handle_blocklist_update(event)

        handler.assert_called_once_with(event)

    def test_listener_no_ad_hoc_setup(self):
        """Test blocklist listener can be attached without ad hoc setup."""
        # This test verifies acceptance criterion:
        # "Blocklist update listener can be attached without ad hoc setup"

        blocker_process_update = Mock()

        # Simple, declarative setup - no ad hoc wiring
        listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(blocker_process_update)
            .build())

        event = BlocklistUpdateEvent(
            block_id='b1',
            domain='malware.com',
            reason='malware detected'
        )

        listener.handle_blocklist_update(event)

        blocker_process_update.assert_called_once_with(event)


class TestListenerBootstrap(unittest.TestCase):
    """Tests for ListenerBootstrap."""

    def test_bootstrap_register_listener(self):
        """Test registering listeners with bootstrap."""
        bootstrap = ListenerBootstrap('test-service')
        listener1 = Mock()
        listener2 = Mock()

        bootstrap.register_listener('classified', listener1)
        bootstrap.register_listener('blocklist', listener2)

        self.assertEqual(len(bootstrap.listeners), 2)
        self.assertIn('classified', bootstrap.list_listeners())
        self.assertIn('blocklist', bootstrap.list_listeners())

    def test_bootstrap_fluent_api(self):
        """Test bootstrap uses fluent API for chaining."""
        bootstrap = ListenerBootstrap('test-service')
        listener1 = Mock()
        listener2 = Mock()

        result = (bootstrap
            .register_listener('l1', listener1)
            .register_listener('l2', listener2))

        self.assertIsInstance(result, ListenerBootstrap)
        self.assertEqual(len(bootstrap.listeners), 2)

    def test_bootstrap_get_listener(self):
        """Test getting specific listener."""
        bootstrap = ListenerBootstrap('test-service')
        listener = Mock()

        bootstrap.register_listener('test-listener', listener)

        retrieved = bootstrap.get_listener('test-listener')
        self.assertEqual(retrieved, listener)

    def test_bootstrap_duplicate_registration(self):
        """Test bootstrap rejects duplicate listener names."""
        bootstrap = ListenerBootstrap('test-service')
        listener = Mock()

        bootstrap.register_listener('listener', listener)

        with self.assertRaises(ValueError):
            bootstrap.register_listener('listener', listener)

    def test_bootstrap_not_running_initially(self):
        """Test bootstrap is not running initially."""
        bootstrap = ListenerBootstrap('test-service')

        self.assertFalse(bootstrap.is_running())

    def test_bootstrap_repr(self):
        """Test bootstrap string representation."""
        bootstrap = ListenerBootstrap('my-service')
        listener = Mock()

        bootstrap.register_listener('listener1', listener)

        repr_str = repr(bootstrap)

        self.assertIn('my-service', repr_str)
        self.assertIn('listener1', repr_str)


class TestListenerIntegration(unittest.TestCase):
    """Integration tests for listener wiring."""

    def test_classified_listener_wiring(self):
        """
        Test full wiring of classified-results listener.
        Acceptance criterion: "Consumer wiring is reusable and environment-driven"
        """
        # Environment-driven config
        config = ListenerConfig.get_classifier_consumer_config()

        # Handler (domain logic - injected)
        handler = Mock()

        # Listener wiring (reusable)
        listener = (ClassifiedResultsListenerBuilder()
            .with_consumer_config(config)
            .with_classified_result_handler(handler)
            .build())

        # Verify wiring is correct
        self.assertEqual(listener.consumer_config.group_id, config.group_id)
        self.assertEqual(listener.on_classified_result, handler)
        self.assertEqual(
            listener.topics,
            [ListenerConfig.TOPIC_CLASSIFIED_RESULTS]
        )

    def test_blocklist_listener_wiring(self):
        """
        Test full wiring of blocklist-updates listener.
        Acceptance criterion: "Blocklist update listener can be attached without ad hoc setup"
        """
        # Domain logic (blocker service)
        blocker_handler = Mock()

        # Listener wiring - declarative, no ad hoc setup
        listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(blocker_handler)
            .build())

        # Test it works
        event = BlocklistUpdateEvent(
            block_id='b1',
            domain='spam.com',
            reason='spam'
        )

        listener.handle_blocklist_update(event)
        blocker_handler.assert_called_once_with(event)

    def test_bootstrap_multiple_listeners(self):
        """
        Test bootstrap manages multiple listeners.
        Acceptance criterion: "Integration tests cover subscription bootstrap"
        """
        bootstrap = ListenerBootstrap('blocker-service')

        # Setup listeners
        classified_handler = Mock()
        blocklist_handler = Mock()

        classified_listener = (ClassifiedResultsListenerBuilder()
            .with_classified_result_handler(classified_handler)
            .build())

        blocklist_listener = (BlocklistUpdatesListenerBuilder()
            .with_blocklist_update_handler(blocklist_handler)
            .build())

        # Register with bootstrap
        (bootstrap
            .register_listener('classified', classified_listener)
            .register_listener('blocklist', blocklist_listener))

        # Verify bootstrap manages them
        self.assertEqual(len(bootstrap.list_listeners()), 2)
        self.assertIsNotNone(bootstrap.get_listener('classified'))
        self.assertIsNotNone(bootstrap.get_listener('blocklist'))


if __name__ == '__main__':
    unittest.main()