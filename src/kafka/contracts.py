from dataclasses import dataclass
import json

@dataclass
class RawPageEvent:
    page_id: str
    url: str
    content: str
    crawled_at: str = None
    def to_json(self): return json.dumps(self.__dict__)
    @staticmethod
    def from_json(s): return RawPageEvent(**json.loads(s))

@dataclass
class ClassifiedResultEvent:
    result_id: str
    page_id: str
    category: str
    score: float
    classified_at: str = None
    def to_json(self): return json.dumps(self.__dict__)
    @staticmethod
    def from_json(s): return ClassifiedResultEvent(**json.loads(s))

@dataclass
class BlocklistUpdateEvent:
    block_id: str
    domain: str
    reason: str
    updated_at: str = None
    def to_json(self): return json.dumps(self.__dict__)
    @staticmethod
    def from_json(s): return BlocklistUpdateEvent(**json.loads(s))
