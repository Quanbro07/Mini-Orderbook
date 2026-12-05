from pathlib import Path
from src.features.model import FeatureRow

from datetime import datetime, timezone
from dataclasses import dataclass, asdict

import time
import asyncio
import polars as pl
import os

class ParquetFeatureWriter():
    _buffer: list[FeatureRow] = []
    _base_dir: Path
    _symbol: str
    _batch_size: int
    
    _flush_interval_sec: float
    _last_flush_time: float
    _flush_lock: asyncio.Lock
    
    def __init__(self, base_dir: str | Path, symbol:str, batch_size: int, flush_interval_sec=60):
        if batch_size <= 0 or flush_interval_sec <= 0:
            raise ValueError(f"NEGATIVE VALUE: batch_size {batch_size}, flush_interval_sec {flush_interval_sec}")

        if not symbol.strip():
            raise ValueError("EMPTY symbol")
            
        self._base_dir = Path(base_dir)
        self._buffer = []
        self._base_dir = Path(base_dir)
        self._batch_size = batch_size
        self._symbol = symbol
        
        self._flush_interval_sec = flush_interval_sec
        self._last_flush_time = time.monotonic()
        self._flush_lock = asyncio.Lock()
        
    def add_and_check_flush(self, row: FeatureRow) -> bool:
        self._buffer.append(row)
        
        if(len(self._buffer) >= self._batch_size or
           (time.monotonic() - self._last_flush_time) >= self._flush_interval_sec
        ):
            return True
        
        return False
    
    def _write_batch_sync(self, batch: list[FeatureRow]) -> Path:
        # Giờ của sàn
        first_ts_ms = batch[0].event_time_ms
        last_ts_ms = batch[-1].event_time_ms
        
        dt = datetime.fromtimestamp(first_ts_ms / 1000, tz=timezone.utc)

        target_dir = self._base_dir / f"symbol={self._symbol}" / f"date={dt:%Y-%m-%d}" / f"hour={dt:%H}"
        target_dir.mkdir(parents=True, exist_ok=True)
        
        target_file = target_dir / f"part_{first_ts_ms}_{last_ts_ms}.parquet"
        tmp_file = target_dir / f".{target_file.name}.tmp"
        
        rows = [asdict(row) for row in batch]
        
        df = pl.DataFrame(rows)
        df.write_parquet(tmp_file)
        
        os.replace(tmp_file, target_file)
        
        return target_file
    
    async def flush(self) -> Path | None:
        async with self._flush_lock:
            if not self._buffer:
                return None
            
            batch = self._buffer
            self._buffer = []
            self._last_flush_time = time.monotonic()
            
            return await asyncio.to_thread(self._write_batch_sync, batch)
        
    async def close(self)-> Path | None:
        return await self.flush()   
                    