from abc import ABC, abstractmethod


class DataFeed(ABC):
    @abstractmethod
    async def fetch_klines(self, symbol: str, timeframe: str, limit: int) -> list[dict]:
        ...

    @abstractmethod
    async def subscribe(self, symbol: str, timeframe: str, callback) -> None:
        ...

    @abstractmethod
    async def close(self):
        ...
