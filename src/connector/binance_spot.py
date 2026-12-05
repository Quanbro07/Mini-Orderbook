from src.connector.base import BaseExchangeConnector
from collections.abc import AsyncIterator
from src.orderbook.model import (
    OrderbookDiff,
    OrderbookSnapshot
)

import time

class BinanceSpotConnector(BaseExchangeConnector):
    def __init__(self, config):
        super().__init__(config)
    
    def parse_snapshot(snapshot: dict, local_time_ms) -> OrderbookSnapshot:
        
        
    def parse_diff(diff:dict, local_time_ms) -> OrderbookDiff:
        
    
    async def fetch_snapshot(self) -> OrderbookSnapshot:
        """Gọi REST API lấy snapshot độ sâu hiện tại và trả về OrderbookSnapshot đã scale."""

    def stream_diffs(self) -> AsyncIterator[OrderbookDiff]:
        """Mở WebSocket và yield liên tục từng OrderbookDiff đã scale."""