class KafkaProducer:
    def __init__(self, bootstrap_servers='localhost:9092'): pass
    def send_raw_page(self, event, callback=None): pass
    def send_classified_result(self, event, callback=None): pass
    def send_blocklist_update(self, event, callback=None): pass
    def flush(self, timeout=10): pass
    def close(self): pass
