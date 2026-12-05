from src.orderbook.model import PriceLevel
from src.connector.base import BaseExchangeConnector

def parse_level(raw_levels: list, scale) -> tuple[PriceLevel, ...]:
    res_list = []
    
    for raw_price, raw_quant in raw_levels:
        scaled_price = BaseExchangeConnector.scale_to_int(raw_price, scale)
        scaled_quant = BaseExchangeConnector.scale_to_int(raw_quant, scale)
        
        res_list.append(
            PriceLevel(
                price=scaled_price,
                quantity=scaled_quant
            )
        )
        
    return tuple(res_list)


def parse_bids_asks(bids: list, asks: list, scale) -> tuple[tuple[PriceLevel, ...], tuple[PriceLevel, ...]]:
    
    bids_tuple = parse_level(bids, scale)
    asks_tuple = parse_level(asks, scale)
    return bids_tuple, asks_tuple
