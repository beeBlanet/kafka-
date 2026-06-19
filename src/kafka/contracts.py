"""
Shared event contracts for Kafka topics.
These define the structure of messages across all services.
Services use these contracts instead of constructing ad hoc payloads.
"""

from dataclasses import dataclass
from typing import Optional
import json


@dataclass
class RawPageEvent:
    """Event published to raw-pages topic by crawler."""
    page_id: str
    url: str
    content: str
    crawled_at: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            'page_id': self.page_id,
            'url': self.url,
            'content': self.content,
            'crawled_at': self.crawled_at,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @staticmethod
    def from_dict(data: dict) -> 'RawPageEvent':
        return RawPageEvent(
            page_id=data['page_id'],
            url=data['url'],
            content=data['content'],
            crawled_at=data.get('crawled_at'),
        )

    @staticmethod
    def from_json(json_str: str) -> 'RawPageEvent':
        return RawPageEvent.from_dict(json.loads(json_str))


@dataclass
class ClassifiedResultEvent:
    """Event published to classified-results topic by classifier."""
    result_id: str
    page_id: str
    category: str
    score: float
    classified_at: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            'result_id': self.result_id,
            'page_id': self.page_id,
            'category': self.category,
            'score': self.score,
            'classified_at': self.classified_at,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @staticmethod
    def from_dict(data: dict) -> 'ClassifiedResultEvent':
        return ClassifiedResultEvent(
            result_id=data['result_id'],
            page_id=data['page_id'],
            category=data['category'],
            score=data['score'],
            classified_at=data.get('classified_at'),
        )

    @staticmethod
    def from_json(json_str: str) -> 'ClassifiedResultEvent':
        return ClassifiedResultEvent.from_dict(json.loads(json_str))


@dataclass
class BlocklistUpdateEvent:
    """Event published to blocklist-updates topic by blocker."""
    block_id: str
    domain: str
    reason: str
    updated_at: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            'block_id': self.block_id,
            'domain': self.domain,
            'reason': self.reason,
            'updated_at': self.updated_at,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @staticmethod
    def from_dict(data: dict) -> 'BlocklistUpdateEvent':
        return BlocklistUpdateEvent(
            block_id=data['block_id'],
            domain=data['domain'],
            reason=data['reason'],
            updated_at=data.get('updated_at'),
        )

    @staticmethod
    def from_json(json_str: str) -> 'BlocklistUpdateEvent':
        return BlocklistUpdateEvent.from_dict(json.loads(json_str))