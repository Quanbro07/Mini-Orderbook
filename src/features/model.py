from dataclasses import dataclass

@dataclass(frozen=True, slots=True)
class FeatureRow:
    event_time_ms: int
    local_time_ms: int
    
    last_update_id: int
    is_resync: bool
    
    best_bid: float
    best_ask: float
    
    # Khối lượng ở tầng 1
    bid_qty_1: float 
    ask_qty_1: float
    
    mid_price: float # Giá ở giữa
    microprice: float
    
    spread_bps: float # Độ rộng spread tương đối
    
    # Sự mất cân bằng cung cầu ở top mức giá
    # -1 -> +1
    # +: phe mua áp đảo
    # -: phe bán áp đảo
    obi_1: float
    obi_5: float
    obi_10: float
    
    # Dòng chảy tầng 1
    ofi_1: float