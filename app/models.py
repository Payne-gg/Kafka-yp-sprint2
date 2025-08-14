from __future__ import annotations

from typing import List, Optional

import faust


class Message(faust.Record, serializer="json"):
    message_id: str
    sender_id: str
    recipient_id: str
    text: str
    ts: float


class FilteredMessage(faust.Record, serializer="json"):
    message_id: str
    sender_id: str
    recipient_id: str
    text: str
    ts: float
    blocked: bool
    censored: bool
    censor_hits: Optional[List[str]]


class BlockEvent(faust.Record, serializer="json"):
    recipient_id: str
    blocked_user_id: str
    blocked: bool
    ts: float


class CensorConfig(faust.Record, serializer="json"):
    words: List[str]
    ts: float


