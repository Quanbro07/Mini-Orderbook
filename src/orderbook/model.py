from dataclasses import dataclass
from typing import NamedTuple
from enum import Enum

class SYN_STATUS(Enum):
    UNINITIALIZED = 0
    INITIALIZED = 1
    DESYNCED = 2
    
class PriceLevel(NamedTuple):
    price: int
    quantity: int

@dataclass(frozen=True)
class OrderbookSnapshot:
    final_update_id: int
    local_time_ms: int
    asks: tuple[PriceLevel]
    bids: tuple[PriceLevel]
    
@dataclass(frozen=True)
class OrderbookDiff:
    first_update_id: int    # U: ID update đầu tiên
    final_update_id: int     # u: ID update cuối
    exchange_time_ms: int   # E: thời gian sự kiện phát sinh trên máy chủ sàn
    local_time_ms: int
    
    asks: tuple[PriceLevel]
    bids: tuple[PriceLevel]
    prev_final_update_id: int | None = None

class DiffApplyResult(Enum):
    APPLIED = 0
    IGNORED_STALE = 1
    NOT_SYNCED = 2
    GAP_DETECTED = 3
    INVALID_DATA = 4
    CROSSED_BOOK = 5