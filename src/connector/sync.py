""" 
Mô hình Producer - Queue - Consumer:
Trong mỗi phiên đồng bộ (một "session"), OrderbookSyncManager vận hành 2 tác vụ bất đồng bộ (asyncio.Task) 
nói chuyện qua một asyncio.Queue có giới hạn kích thước (maxsize):
"""

from src.connector.base import BaseExchangeConnector
from src.orderbook.Orderbook import LocalOrderbook
from src.orderbook.model import SYN_STATUS, DiffApplyResult
from collections.abc import Callable

import asyncio
import time
import random

class OrderbookSyncManager:

    connector: BaseExchangeConnector
    orderbook: LocalOrderbook
    STOP: object = object()
    on_reset: Callable[[], None] | None
        
    def __init__(self, 
                connector: BaseExchangeConnector, 
                orderbook: LocalOrderbook, 
                on_update = None,
                on_reset:Callable[[], None] | None = None):
        
        self.connector = connector
        self.orderbook = orderbook
        self.on_update = on_update
        
        self.on_reset = on_reset
        
    def check_stop_and_raise_error(self, message):
        if message is self.STOP:
            raise ValueError("SESSION STOP!")
        
    async def _produce_diffs(self, queue):
        try:
            async for diff in self.connector.stream_diffs():
                queue.put_nowait(diff)
        
        except Exception as exc:
            print(f"Producer error: {exc}")
        # Lỗi sẽ bắn ra STOP SIGNAL
        finally:
            try:
                queue.put_nowait(self.STOP)
            # Nếu đầy rút ra 1 giá trị để bỏ vào
            except asyncio.QueueFull:
                queue.get_nowait()
                queue.put_nowait(self.STOP)
    
    async def _run_once(self):  
        # Tạo Queue
        queue = asyncio.Queue(maxsize=self.connector.config.queue_maxsize)
        
        # Chạy nền lấy stream diff
        producer_task = asyncio.create_task(self._produce_diffs(queue))
        try:
            # Lấy gói đầu tiên trong queue ra
            first_diff = await asyncio.wait_for(queue.get(), timeout=15.0)
            self.check_stop_and_raise_error(first_diff)
            
            buffer = [first_diff]
            
            # Gọi snapshot
            snapshot = await self.connector.fetch_snapshot()        
            
            try_count = 0
            while snapshot.final_update_id + 1 < buffer[0].first_update_id:
                if try_count >= 10:
                    raise RuntimeError("GET NEWEST SNAPSHOT FAIL!")
                snapshot = await self.connector.fetch_snapshot()    

                try_count += 1
            
            # Lấy và check điều kiện valid
            self.orderbook.apply_snapshot(snapshot)
            if self.orderbook._status != SYN_STATUS.INITIALIZED:
                raise RuntimeError("SYNC FAILING")
            
            # Đổ queue ra hết bỏ vào orderbook để realtime
            while not queue.empty():
                buffer.append(queue.get_nowait())
            
            for diff in buffer:
                self.check_stop_and_raise_error(diff)
                diff_res = self.orderbook.apply_diff(diff)
                
                if not self.orderbook.is_ready:
                    raise RuntimeError("SYNC FAILING")
            
            
            if not self.orderbook.is_ready:
                raise RuntimeError(" FAILLING INIT ORDERBOOK")
            
            # Loop vô hạn để dổ dữ liệu tiếp theo
            while True:
                diff = await asyncio.wait_for(queue.get(), timeout=15.0)
                self.check_stop_and_raise_error(diff)
                
                diff_res = self.orderbook.apply_diff(diff)
                if not self.orderbook.is_ready:
                    raise RuntimeError("SYNC FAILING")
                
                if self.on_update is not None and self.orderbook.is_ready:
                    self.on_update(self.orderbook, diff)
            
        finally:
            producer_task.cancel()
            # Đảm bảo websocket đóng hẳn
            try:
                await producer_task
            except asyncio.CancelledError: 
                pass
                
    # Hàm chạy cho main
    async def run(self):
        min_delay = self.connector.config.reconnect_min_delay_sec
        max_delay = self.connector.config.reconnect_max_delay_sec
        
        delay = min_delay
        
        while True:
            
            # Làm sạch orderbook và báo về tầng trên (ví dụ extractor.reset())
            self.orderbook.reset()
            if self.on_reset is not None:
                self.on_reset()
            
            # Bấm giờ
            started_at = time.monotonic()
            
            try:
                await self._run_once()
                
            except asyncio.CancelledError as exc:
                raise
            except Exception as exc:
                if time.monotonic() - started_at >= 60:
                    delay = min_delay
                else:
                    print(f"ERROR: {exc}")
                    sleep_sec = delay + random.uniform(0, delay * 0.2)
                    await asyncio.sleep(sleep_sec)
                    
                    delay = min(delay * 2, max_delay)