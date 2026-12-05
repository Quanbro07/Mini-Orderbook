from itertools import accumulate
from src.orderbook.model import PriceLevel
from src.orderbook.Orderbook import LocalOrderbook, OrderbookDiff
from src.features.model import FeatureRow

class MicrostructureExtractor:
    _prev_bid_price: int | None = None
    _prev_bid_qty: int | None = None
    _prev_ask_price: int | None = None
    _prev_ask_qty:  int | None = None
    
    scale: int
    
    def __init__(self, scale: int):
        if scale <= 0:
            raise ValueError("SCALE must be possitive")
        
        self._prev_bid_price = None
        self._prev_bid_qty = None
        self._prev_ask_price = None
        self._prev_ask_qty = None
            
        self.scale = scale
    
    def reset(self):
        self._prev_bid_price = None
        self._prev_bid_qty = None
        self._prev_ask_price = None
        self._prev_ask_qty = None
        self.scale
        
    # Obi theo tầng 1, 5, 10
    def extract_obi(self, top_bids: list[PriceLevel], top_asks: list[PriceLevel])-> tuple[float, float, float]:
        
        if not top_bids:
            raise ValueError("Empty Bid List")
        if not top_asks:
            raise ValueError("Empty Ask List")
        
        volume_bids = list(accumulate(level.quantity for level in top_bids))
        volume_asks = list(accumulate(level.quantity for level in top_asks))
        
        bid_size = len(volume_bids)
        ask_size = len(volume_asks)
        
        res = []
        
        for k in [1, 5, 10]:
        # Ko có volume nào
            index_bid = min(k, bid_size) - 1
            index_ask = min(k, ask_size) - 1
            
            vb = volume_bids[index_bid]
            va = volume_asks[index_ask]
            
            total = vb + va        
            if total == 0:
                raise ValueError(f"EMPTY VOLUME at {k} depth! Feature extract OBI")
            
            obi_k = (vb - va) / total
            res.append(obi_k)    
        
        return res[0], res[1], res[2]
            
    def extract_ofi(self, bid_price: int, bid_qty:int, ask_price:int, ask_qty:int)-> float:
        if self._prev_bid_price is None:
            self._prev_bid_price = bid_price
            self._prev_bid_qty = bid_qty
            self._prev_ask_price = ask_price
            self._prev_ask_qty = ask_qty
            
            return 0.0
        
        # Delta Bid
        if bid_price > self._prev_bid_price:
            delta_bid = bid_qty
        elif bid_price == self._prev_bid_price:
            delta_bid = bid_qty - self._prev_bid_qty
        else:
            delta_bid = -self._prev_bid_qty
            
        # Delta Ask
        if ask_price < self._prev_ask_price:
            delta_ask = ask_qty
        elif ask_price == self._prev_ask_price:
            delta_ask = ask_qty - self._prev_ask_qty
        else:
            delta_ask = -self._prev_ask_qty
        
        self._prev_bid_price = bid_price
        self._prev_bid_qty = bid_qty
        self._prev_ask_price = ask_price
        self._prev_ask_qty = ask_qty
        
        return (delta_bid - delta_ask) / self.scale
    
    def extract(self, orderbook: LocalOrderbook, event_time_ms: int, local_time_ms: int) -> FeatureRow | None:
        
        if not orderbook.is_ready or orderbook._last_update_id is None: 
            return None
        
        top_bids, top_asks = orderbook.get_top_levels(10)
        
        if not top_bids or not top_asks: 
            return None
        
        obi_1, obi_5, obi_10 = self.extract_obi(top_bids, top_asks)
        
        is_resync = self._prev_bid_price is None
        
        best_bid = top_bids[0].price
        bid_qty_1 = top_bids[0].quantity
        
        best_ask = top_asks[0].price
        ask_qty_1 = top_asks[0].quantity
        
        if bid_qty_1 + ask_qty_1 == 0: 
            return None
        if best_bid + best_ask <= 0: 
            return None
        
        ofi_1 = self.extract_ofi(
            bid_price=best_bid,
            bid_qty=bid_qty_1,
            ask_price=best_ask,
            ask_qty=ask_qty_1
        )
        
        best_bid /= self.scale
        bid_qty_1 /= self.scale
        best_ask /= self.scale
        ask_qty_1 /= self.scale
        
        
        mid_price = (best_ask + best_bid) / 2
        
        if mid_price <= 0: 
            return None
        
        microprice = (best_bid * ask_qty_1 + best_ask * bid_qty_1) / (ask_qty_1 + bid_qty_1)
        spread_bps = ((best_ask - best_bid) / mid_price) * 10_000
        
        return FeatureRow(
            event_time_ms=event_time_ms,
            local_time_ms=local_time_ms,
            
            last_update_id=orderbook._last_update_id,
            is_resync=is_resync,
            
            best_bid=best_bid,
            best_ask=best_ask,
            bid_qty_1=bid_qty_1,
            ask_qty_1=ask_qty_1,
            
            mid_price=mid_price,
            microprice=microprice,
            spread_bps=spread_bps, 
            
            obi_1=obi_1,
            obi_5=obi_5,
            obi_10=obi_10,
            
            ofi_1 = ofi_1
        )
        
        
    