from decimal import Decimal
from decimal import Decimal, InvalidOperation
from abc import ABC, abstractmethod
from src.config import ExchangeConfig
from src.orderbook.model import OrderbookDiff, OrderbookSnapshot
from collections.abc import AsyncIterator
# Scale thành int tránh lỗi float
# Mặc định step chuẩn Mỹ

class BaseExchangeConnector(ABC):
    def __init__(self, config: ExchangeConfig) -> None:
        self._config = config

    @property
    def config(self) -> ExchangeConfig:
        return self._config

    @abstractmethod
    async def fetch_snapshot(self) -> OrderbookSnapshot:
        """Gọi REST API lấy snapshot độ sâu hiện tại và trả về OrderbookSnapshot đã scale."""

    @abstractmethod
    def stream_diffs(self) -> AsyncIterator[OrderbookDiff]:
        """Mở WebSocket và yield liên tục từng OrderbookDiff đã scale."""
        
    @staticmethod
    def scale_to_int(
    value_str: str,
    scale: int,
    decimal_sep: str = '.',
    thousands_sep:str | None = None
    ) -> int:
    
        if scale <= 0:
            raise ValueError(f"INVALID! Scale {scale} must be possitive")
        
        
        scaled_value = Decimal(value_str) * Decimal(scale)

        if scaled_value != scaled_value.to_integral_value():    
            raise ValueError(f"Value {value_str} has more decimals places than {scale}")
        
        if thousands_sep is not None and decimal_sep == thousands_sep:
            raise ValueError("decimal_sep và thousands_sep cannot be the same")
        
        cleaned = value_str.strip()
        
        if not cleaned:    
            raise ValueError("Value must not be empty")
        
        if thousands_sep:
            cleaned = cleaned.replace(thousands_sep, "")
        
        if decimal_sep != ".":
            cleaned = cleaned.replace(decimal_sep, ".")
        
        try:
            dec = Decimal(cleaned)
        except InvalidOperation as exc:
            raise ValueError(f"Không thể parse '{value_str}' thành Decimal") from exc

        if not dec.is_finite():
            raise ValueError(f"Giá trị không hữu hạn: '{value_str}'")

        scaled = dec * Decimal(scale)
        if scaled != scaled.to_integral_value():
            raise ValueError(
                f"Giá trị '{value_str}' có độ chính xác vượt quá scale={scale}"
            )
        
        return int(scaled)