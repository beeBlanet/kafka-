class KafkaConsumer:
    def __init__(self, bootstrap_servers='localhost:9092', group_id='default', auto_offset_reset='earliest'):
        self.consumer = None
    def subscribe_all(self): pass
    def subscribe_to_topics(self, topics): pass
    def poll_and_deserialize(self, timeout=1.0): return None
    def consume_with_callback(self, raw_page_callback=None, classified_result_callback=None, blocklist_update_callback=None, timeout=1.0): pass
    def close(self): pass
