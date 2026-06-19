"""
Test suite for Kafka serialization and deserialization.
Ensures event contracts are properly serialized to JSON and deserialized back.
"""

import unittest
import json
from kafka.contracts import RawPageEvent, ClassifiedResultEvent, BlocklistUpdateEvent


class TestRawPageEventSerialization(unittest.TestCase):
    """Tests for RawPageEvent serialization and deserialization."""

    def test_raw_page_to_dict(self):
        """Test converting RawPageEvent to dictionary."""
        event = RawPageEvent(
            page_id='page-001',
            url='https://example.com',
            content='<html>...</html>',
            crawled_at='2026-06-19T10:00:00Z'
        )

        result = event.to_dict()

        self.assertEqual(result['page_id'], 'page-001')
        self.assertEqual(result['url'], 'https://example.com')
        self.assertEqual(result['content'], '<html>...</html>')
        self.assertEqual(result['crawled_at'], '2026-06-19T10:00:00Z')

    def test_raw_page_to_json(self):
        """Test converting RawPageEvent to JSON string."""
        event = RawPageEvent(
            page_id='page-001',
            url='https://example.com',
            content='<html>...</html>'
        )

        json_str = event.to_json()

        # Verify it's valid JSON
        parsed = json.loads(json_str)
        self.assertEqual(parsed['page_id'], 'page-001')
        self.assertEqual(parsed['url'], 'https://example.com')

    def test_raw_page_from_dict(self):
        """Test creating RawPageEvent from dictionary."""
        data = {
            'page_id': 'page-002',
            'url': 'https://test.com',
            'content': '<div>test</div>',
            'crawled_at': '2026-06-19T11:00:00Z'
        }

        event = RawPageEvent.from_dict(data)

        self.assertEqual(event.page_id, 'page-002')
        self.assertEqual(event.url, 'https://test.com')
        self.assertEqual(event.content, '<div>test</div>')
        self.assertEqual(event.crawled_at, '2026-06-19T11:00:00Z')

    def test_raw_page_from_json(self):
        """Test creating RawPageEvent from JSON string."""
        json_str = '{"page_id": "page-003", "url": "https://another.com", "content": "data", "crawled_at": null}'

        event = RawPageEvent.from_json(json_str)

        self.assertEqual(event.page_id, 'page-003')
        self.assertEqual(event.url, 'https://another.com')
        self.assertIsNone(event.crawled_at)

    def test_raw_page_round_trip(self):
        """Test serialization and deserialization round trip."""
        original = RawPageEvent(
            page_id='page-004',
            url='https://roundtrip.com',
            content='round trip test',
            crawled_at='2026-06-19T12:00:00Z'
        )

        json_str = original.to_json()
        restored = RawPageEvent.from_json(json_str)

        self.assertEqual(original.page_id, restored.page_id)
        self.assertEqual(original.url, restored.url)
        self.assertEqual(original.content, restored.content)
        self.assertEqual(original.crawled_at, restored.crawled_at)


class TestClassifiedResultEventSerialization(unittest.TestCase):
    """Tests for ClassifiedResultEvent serialization and deserialization."""

    def test_classified_result_to_json(self):
        """Test converting ClassifiedResultEvent to JSON string."""
        event = ClassifiedResultEvent(
            result_id='result-001',
            page_id='page-001',
            category='news',
            score=0.97,
            classified_at='2026-06-19T10:05:00Z'
        )

        json_str = event.to_json()
        parsed = json.loads(json_str)

        self.assertEqual(parsed['category'], 'news')
        self.assertEqual(parsed['score'], 0.97)

    def test_classified_result_from_json(self):
        """Test creating ClassifiedResultEvent from JSON string."""
        json_str = '{"result_id": "r-001", "page_id": "p-001", "category": "tech", "score": 0.85, "classified_at": null}'

        event = ClassifiedResultEvent.from_json(json_str)

        self.assertEqual(event.category, 'tech')
        self.assertEqual(event.score, 0.85)
        self.assertIsNone(event.classified_at)

    def test_classified_result_round_trip(self):
        """Test serialization and deserialization round trip."""
        original = ClassifiedResultEvent(
            result_id='result-002',
            page_id='page-002',
            category='business',
            score=0.76
        )

        json_str = original.to_json()
        restored = ClassifiedResultEvent.from_json(json_str)

        self.assertEqual(original.result_id, restored.result_id)
        self.assertEqual(original.category, restored.category)
        self.assertEqual(original.score, restored.score)


class TestBlocklistUpdateEventSerialization(unittest.TestCase):
    """Tests for BlocklistUpdateEvent serialization and deserialization."""

    def test_blocklist_update_to_json(self):
        """Test converting BlocklistUpdateEvent to JSON string."""
        event = BlocklistUpdateEvent(
            block_id='block-001',
            domain='spam-example.com',
            reason='phishing',
            updated_at='2026-06-19T10:10:00Z'
        )

        json_str = event.to_json()
        parsed = json.loads(json_str)

        self.assertEqual(parsed['domain'], 'spam-example.com')
        self.assertEqual(parsed['reason'], 'phishing')

    def test_blocklist_update_from_json(self):
        """Test creating BlocklistUpdateEvent from JSON string."""
        json_str = '{"block_id": "b-001", "domain": "malware.com", "reason": "malware", "updated_at": null}'

        event = BlocklistUpdateEvent.from_json(json_str)

        self.assertEqual(event.domain, 'malware.com')
        self.assertEqual(event.reason, 'malware')

    def test_blocklist_update_round_trip(self):
        """Test serialization and deserialization round trip."""
        original = BlocklistUpdateEvent(
            block_id='block-002',
            domain='fraud.com',
            reason='fraud detection'
        )

        json_str = original.to_json()
        restored = BlocklistUpdateEvent.from_json(json_str)

        self.assertEqual(original.block_id, restored.block_id)
        self.assertEqual(original.domain, restored.domain)
        self.assertEqual(original.reason, restored.reason)


class TestMultipleEventsHandling(unittest.TestCase):
    """Tests for handling multiple event types."""

    def test_different_events_serialize_independently(self):
        """Test that different event types can be serialized independently."""
        raw_page = RawPageEvent(page_id='p1', url='url1', content='c1')
        classified = ClassifiedResultEvent(result_id='r1', page_id='p1', category='cat1', score=0.5)
        blocklist = BlocklistUpdateEvent(block_id='b1', domain='d1', reason='reason1')

        raw_json = raw_page.to_json()
        classified_json = classified.to_json()
        blocklist_json = blocklist.to_json()

        # Verify all are valid JSON
        json.loads(raw_json)
        json.loads(classified_json)
        json.loads(blocklist_json)

        # Verify they have different structures
        self.assertIn('url', raw_json)
        self.assertIn('category', classified_json)
        self.assertIn('domain', blocklist_json)


if __name__ == '__main__':
    unittest.main()