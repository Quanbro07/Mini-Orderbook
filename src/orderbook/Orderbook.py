"""
Logic Orderbook
"""

from sortedcontainers import SortedDict
from dataclasses import dataclass
from typing import NamedTuple
from itertools import islice

from src.orderbook.model import (
    DiffApplyResult,
    OrderbookDiff,
    OrderbookSnapshot,
    PriceLevel,
    SYN_STATUS,
)


class LocalOrderbook:
    _symbol: str
    _scale: int = 100_000_000
    
    _status: SYN_STATUS
    _last_update_id: int | None
    _awaiting_first_diff: bool = False
    _last_exchange_time_ms: int | None
    _last_local_time_ms: int | None
    
    _ask_levels: SortedDict # Bên 'chào bán'
    _bid_levels: SortedDict # Bên 'mua'
    
    def __init__(self, symbol:str, scale: int = 100_000_000):
        if scale <= 0:
            raise ValueError("INVALID! Scale must be > 0")
        
        symbol = symbol.strip().upper()
        if len(symbol) == 0:
            raise ValueError(f"INVALID SYMBOL LEN! {len(symbol)}")
        
        self._symbol = symbol
        self._scale = scale
        
        self._status = SYN_STATUS.UNINITIALIZED
        self._last_update_id = None
        self._awaiting_first_diff = False
        self._last_exchange_time_ms = None
        self._last_local_time_ms = None
        
        self._ask_levels = SortedDict()
        self._bid_levels = SortedDict()

    @property
    def symbol(self):
        return self._symbol
    
    @property
    def scale(self):
        return self._scale
    
    @property 
    def last_update_id(self):
        return self.last_update_id
    
    # Apply Snapshot vào LocalOrderbook
    def apply_snapshot(self, snapshot: OrderbookSnapshot):
        
        # Check Valid
        if (snapshot.local_time_ms < 0
        or len(snapshot.asks) == 0
        or len(snapshot.bids) == 0
        ):
            raise ValueError(f"INVALID data! Len > 0 & time >= 0")
        
        new_asks = SortedDict()
        new_bids = SortedDict()
        
        # Loop 
        
        # Asks
        for price, quant in snapshot.asks:
            
            # Check giá trị phải dương
            if price <= 0:
                raise ValueError(f"INVALID PRICE! {price} <= 0")
            
            if quant < 0:
                raise ValueError(f"INVALID NEGATIVE QUANT! {quant} < 0")
            
            if quant > 0:
                new_asks[price] = quant
        
        # Bids
        for price, quant in snapshot.bids:
            
            # Check giá trị phải dương
            if price <= 0:
                raise ValueError(f"INVALID PRICE! {price}<= 0")
            if quant < 0:
                raise ValueError(f"INVALID NEGATIVE QUANT! {quant} < 0")
            
            
            if quant > 0:
                new_bids[price] = quant
        
        # Check sau khi thêm
        if len(new_asks) == 0 or len(new_bids) == 0:
            raise ValueError(f"INVALID length for new_asks OR new_bids")
        
        if new_bids.peekitem(-1)[0] >= new_asks.peekitem(0)[0]:
            raise ValueError(f"INVALID: CROSSED BOOK")
        
        if snapshot.final_update_id < 0:
            raise ValueError(f"INVALID final_update_id! {snapshot.final_update_id}")
        
        # Set trạng thái atomic
        self._ask_levels = new_asks
        self._bid_levels = new_bids
        
        self._last_update_id = snapshot.final_update_id
        self._awaiting_first_diff = True
        self._last_local_time_ms = snapshot.local_time_ms
        self._last_exchange_time_ms = None
        
        self._status = SYN_STATUS.INITIALIZED
    
    
    def apply_diff(self, diff: OrderbookDiff)-> DiffApplyResult:
        if self._status != SYN_STATUS.INITIALIZED:
            return DiffApplyResult.NOT_SYNCED
        
        if not self._check_valid_data_diff(diff):
            self._status = SYN_STATUS.DESYNCED
            return DiffApplyResult.INVALID_DATA
        
        # Check có phải gói tin cũ
        if diff.final_update_id <= self._last_update_id:
            return DiffApplyResult.IGNORED_STALE

        # Check tính liên tục
        # awaiting_first_diff = True: Check first_update_id <= mốc_hiện_tại + 1 <= final_update_id
        # = False: first_update_id phải bằng chính xác mốc_hiện_tại + 1
        if self._awaiting_first_diff:
            if not(diff.first_update_id <= self._last_update_id + 1 <= diff.final_update_id):
                self._status = SYN_STATUS.DESYNCED
                return DiffApplyResult.GAP_DETECTED
        else:
            if diff.first_update_id != self._last_update_id + 1:
                self._status = SYN_STATUS.DESYNCED
                return DiffApplyResult.GAP_DETECTED
        
        # Cập nhật diff vào Orderbook
        for price, quant in diff.asks:
            
            if quant == 0:
                self._ask_levels.pop(price, None)
            else:
                self._ask_levels[price] = quant
        
        for price, quant in diff.bids:
                    
            if quant == 0:
                self._bid_levels.pop(price, None)
            else:
                self._bid_levels[price] = quant
                
        # Cập nhật
        self._last_update_id = diff.final_update_id
        self._last_exchange_time_ms = diff.exchange_time_ms
        self._last_local_time_ms = diff.local_time_ms
        self._awaiting_first_diff = False
        
        # Kiểm tra bất biến
        if (len(self._ask_levels) == 0 or len(self._bid_levels) == 0
            or
            self._ask_levels.peekitem(0)[0] <= self._bid_levels.peekitem(-1)[0]
        ):
            self._status = SYN_STATUS.DESYNCED
            return DiffApplyResult.CROSSED_BOOK
        
        return DiffApplyResult.APPLIED
    
    
    
    # Helper
    @staticmethod
    def _check_valid_data_diff(diff: OrderbookDiff)->bool:
        # Phải dương
        if diff.first_update_id < 0 or diff.final_update_id < 0:
            return False
        
        # Phải U < u
        if diff.first_update_id > diff.final_update_id:
            return False
        
        # Phải dương
        if diff.exchange_time_ms < 0 or diff.local_time_ms < 0:
            return False
        
        # Phải price > 0 && quant >= 0
        for price, quant in diff.asks:
            if price <= 0 or quant < 0:
                return False
            
        for price, quant in diff.bids:
            if price <= 0 or quant < 0:
                return False
            
        return True
    
    
    # Sup
    @property
    def is_ready(self):
        if (self._status == SYN_STATUS.INITIALIZED and 
            len(self._bid_levels) > 0 and 
            len(self._ask_levels) > 0):
                return True
        
        return False
    
    def reset(self):
        self._ask_levels = SortedDict()
        self._bid_levels = SortedDict()
        self._last_update_id = None
        self._awaiting_first_diff = False
        self._last_exchange_time_ms = None
        self._last_local_time_ms = None
        self._status = SYN_STATUS.UNINITIALIZED        
    
    def get_best_bid(self) -> PriceLevel | None:
        if not self.is_ready:
            return None
        
        price, quant = self._bid_levels.peekitem(-1)
        return PriceLevel(price, quant)
            
    def get_best_ask(self) -> PriceLevel | None:
        if not self.is_ready:
            return None
            
        price, quant = self._ask_levels.peekitem(0)
        return PriceLevel(price, quant)
    
    def get_top_levels(self, depth: int)-> tuple[list[PriceLevel], list[PriceLevel]]:
        if depth <= 0:
            raise ValueError(f"INVALID depth! {depth} <= 0")

        if not self.is_ready:
            return [], []

        best_bids = [
            PriceLevel(price, quant)
            for price, quant in islice(reversed(self._bid_levels.items()), depth)
        ]
        best_asks = [
            PriceLevel(price, quant)
            for price, quant in islice(self._ask_levels.items(), depth)
        ]

        return best_bids, best_asks