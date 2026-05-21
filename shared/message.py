from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
import time


class MsgType(StrEnum):
    KLINE = "kline"
    SENTIMENT = "sentiment"
    SIGNAL = "signal"
    ORDER_CMD = "order_cmd"
    ORDER_UPDATE = "order_update"
    TRADE = "trade"
    RISK_EVENT = "risk_event"
    PARAM_UPDATE = "param_update"
    SHUTDOWN = "shutdown"


@dataclass(slots=True)
class Message:
    type: MsgType
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)
    source: str = ""
