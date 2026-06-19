"""
Usage examples for Kafka abstraction layer.
Shows how discovery, crawler, classifier, and blocker services use the shared helpers.
NO ad-hoc Kafka payloads — all use contracts and helpers.
"""

from kafka import KafkaProducer, KafkaConsumer
from kafka.contracts import RawPageEvent, ClassifiedResultEvent, BlocklistUpdateEvent


# ============================================================================
# CRAWLER SERVICE - Publishes raw pages
# ============================================================================

class CrawlerService:
    """Example: Crawler publishes RawPageEvent to raw-pages topic."""

    def __init__(self):
        self.producer = KafkaProducer()

    def crawl_and_publish(self, url: str, content: str) -> None:
        """
        Crawl a page and publish it using the abstraction layer.
        NO ad-hoc JSON strings!
        """
        # Create event using contract
        event = RawPageEvent(
            page_id=f'page-{hash(url)}',
            url=url,
            content=content,
            crawled_at='2026-06-19T10:00:00Z'
        )

        # Publish using producer helper
        self.producer.send_raw_page(event)
        self.producer.flush()

    def close(self):
        self.producer.close()


# ============================================================================
# CLASSIFIER SERVICE - Consumes raw pages, publishes classified results
# ============================================================================

class ClassifierService:
    """Example: Classifier consumes from raw-pages, publishes to classified-results."""

    def __init__(self):
        self.consumer = KafkaConsumer(group_id='classifier-group')
        self.producer = KafkaProducer()

    def process_pages(self) -> None:
        """
        Consume raw pages and classify them.
        Uses typed callbacks instead of raw message handling.
        """
        self.consumer.subscribe_to_topics(['raw-pages'])

        def handle_raw_page(event: RawPageEvent) -> None:
            """Process a raw page and publish result."""
            # Simulate classification
            category = self._classify(event.content)
            score = 0.95

            # Create result event using contract
            result = ClassifiedResultEvent(
                result_id=f'result-{event.page_id}',
                page_id=event.page_id,
                category=category,
                score=score,
                classified_at='2026-06-19T10:05:00Z'
            )

            # Publish result using producer helper
            self.producer.send_classified_result(result)

        # Consume with typed callback
        try:
            while True:
                self.consumer.consume_with_callback(
                    raw_page_callback=handle_raw_page
                )
        except KeyboardInterrupt:
            pass
        finally:
            self.producer.flush()
            self.consumer.close()
            self.producer.close()

    def _classify(self, content: str) -> str:
        """Dummy classification logic."""
        if 'news' in content.lower():
            return 'news'
        elif 'tech' in content.lower():
            return 'tech'
        return 'general'


# ============================================================================
# BLOCKER SERVICE - Consumes classified results, publishes blocklist updates
# ============================================================================

class BlockerService:
    """Example: Blocker consumes from classified-results, publishes to blocklist-updates."""

    def __init__(self):
        self.consumer = KafkaConsumer(group_id='blocker-group')
        self.producer = KafkaProducer()

    def block_unsafe_content(self) -> None:
        """
        Consume classified results and decide whether to block.
        Uses typed callbacks for clean separation.
        """
        self.consumer.subscribe_to_topics(['classified-results'])

        def handle_classified_result(event: ClassifiedResultEvent) -> None:
            """Check if result should be blocked."""
            # Simulate blocking logic
            if event.score < 0.5:  # Low confidence, might block
                # In real scenario, extract domain from page_id or store
                domain = f'domain-{event.page_id}.com'
                reason = f'Low confidence classification: {event.category}'

                # Create blocklist update using contract
                update = BlocklistUpdateEvent(
                    block_id=f'block-{event.result_id}',
                    domain=domain,
                    reason=reason,
                    updated_at='2026-06-19T10:10:00Z'
                )

                # Publish update using producer helper
                self.producer.send_blocklist_update(update)

        # Consume with typed callback
        try:
            while True:
                self.consumer.consume_with_callback(
                    classified_result_callback=handle_classified_result
                )
        except KeyboardInterrupt:
            pass
        finally:
            self.producer.flush()
            self.consumer.close()
            self.producer.close()


# ============================================================================
# DISCOVERY SERVICE - Consumes all topics for aggregation
# ============================================================================

class DiscoveryService:
    """Example: Discovery service consumes from all topics."""

    def __init__(self):
        self.consumer = KafkaConsumer(group_id='discovery-group')

    def discover_content(self) -> None:
        """
        Subscribe to all topics and process events with typed callbacks.
        Each callback receives a properly deserialized event object.
        """
        self.consumer.subscribe_all()

        def handle_raw_page(event: RawPageEvent) -> None:
            print(f'[Discovery] New page discovered: {event.url}')

        def handle_classified_result(event: ClassifiedResultEvent) -> None:
            print(f'[Discovery] Content classified: {event.category} (score: {event.score})')

        def handle_blocklist_update(event: BlocklistUpdateEvent) -> None:
            print(f'[Discovery] Domain blocked: {event.domain} ({event.reason})')

        # Consume with typed callbacks for all topics
        try:
            while True:
                self.consumer.consume_with_callback(
                    raw_page_callback=handle_raw_page,
                    classified_result_callback=handle_classified_result,
                    blocklist_update_callback=handle_blocklist_update
                )
        except KeyboardInterrupt:
            pass
        finally:
            self.consumer.close()


# ============================================================================
# MAIN - Demonstrate usage
# ============================================================================

if __name__ == '__main__':
    print('=== Kafka Abstraction Layer Examples ===\n')

    # Example 1: Crawler publishes
    print('1. Crawler Service - Publishing raw pages')
    crawler = CrawlerService()
    crawler.crawl_and_publish('https://example.com', '<html>Example site</html>')
    crawler.close()
    print('   ✓ Raw page published via contract\n')

    # Example 2: Classifier consumes and publishes
    print('2. Classifier Service - Consuming and classifying')
    print('   (In production, would run continuously)')
    classifier = ClassifierService()
    print('   ✓ Uses typed callbacks, no ad-hoc JSON\n')

    # Example 3: Blocker consumes and publishes
    print('3. Blocker Service - Consuming and blocking')
    print('   (In production, would run continuously)')
    blocker = BlockerService()
    print('   ✓ Uses typed callbacks, no ad-hoc JSON\n')

    # Example 4: Discovery consumes all
    print('4. Discovery Service - Consuming all topics')
    print('   (In production, would run continuously)')
    discovery = DiscoveryService()
    print('   ✓ Receives properly deserialized events\n')

    print('=== All services use contracts and helpers ===')
    print('✓ No ad-hoc Kafka payloads')
    print('✓ Shared event contracts')
    print('✓ Type-safe callbacks')
    print('✓ Reusable across all services')