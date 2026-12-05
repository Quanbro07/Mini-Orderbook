from src.connector.base import BaseExchangeConnector
from collections.abc import AsyncIterator
from src.orderbook.model import (
    OrderbookDiff,
    OrderbookSnapshot,
    PriceLevel
)
from src.connector.helper import parse_bids_asks

import time
import json
import httpx
import websockets


class BinanceSpotConnector(BaseExchangeConnector):
    def __init__(self, config):
        super().__init__(config)
    
    def parse_snapshot(self, snapshot: dict, local_time_ms: int) -> OrderbookSnapshot:
        if (local_time_ms < 0):
            raise ValueError(f"Time must be possitive {local_time_ms}")
        
        bids, asks = parse_bids_asks(bids=snapshot['bids'], asks= snapshot["asks"],
                                scale=self.config.scale)
                
        return OrderbookSnapshot(
            final_update_id=snapshot["lastUpdateId"],
            local_time_ms=local_time_ms,
            bids=bids,
            asks=asks
        )
        
    def parse_diff(self, diff:dict, local_time_ms: int) -> OrderbookDiff:
        if diff.get("e") != "depthUpdate":
            raise ValueError(f"Wrong Event Type {diff.get("e")}")
        
        if local_time_ms < 0:
            raise ValueError(f"Time must be possitive {local_time_ms}")
        
        if diff.get("s") != self.config.symbol:
            raise ValueError(f"MISSMATH SYMBOL! {diff.get("s")} != {self.config.symbol}")
                
        
        bids, asks = parse_bids_asks(bids=diff['b'], asks= diff["a"],
                        scale=self.config.scale)
        
        return OrderbookDiff(
            first_update_id=diff['U'],
            final_update_id=diff['u'],
            exchange_time_ms=diff['E'],
            local_time_ms=local_time_ms,
            bids=bids,
            asks=asks    
        )
    
    async def fetch_snapshot(self) -> OrderbookSnapshot:
        """Gọi REST API lấy snapshot độ sâu hiện tại và trả về OrderbookSnapshot đã scale."""
        async with httpx.AsyncClient(timeout=10) as client:
            params = {
                "limit": self.config.snapshot_limit,
                "symbol": self.config.symbol
            }
            
            snapshot_url = self.config.rest_url
            
            response = await client.get(snapshot_url, params=params)
            
            local_time_ms = int(time.time() * 1000)
            
            response.raise_for_status()
            return self.parse_snapshot(response.json(), local_time_ms)

    async def stream_diffs(self) -> AsyncIterator[OrderbookDiff]:
        """Mở WebSocket và yield liên tục từng OrderbookDiff đã scale."""
        stream_url = self.config.ws_base_url + f"/{self.config.symbol.lower()}@depth@{self.config.depth_update_speed}"
        
        async with websockets.connect(
            stream_url,
            ping_interval=20,
            ping_timeout=20) as ws:

            async for raw_message in ws:
                local_time_ms = int(time.time() * 1000)
                
                message = json.loads(raw_message)
                yield self.parse_diff(message, local_time_ms)