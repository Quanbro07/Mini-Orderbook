from dataclasses import dataclass
from pathlib import Path
import yaml


@dataclass(frozen=True)
class ExchangeConfig:
    exchange: str
    symbol: str
    scale: int
    ws_base_url: str
    rest_url: str
    snapshot_limit: int = 1000
    depth_update_speed: int = 100
    queue_maxsize: int = 5000
    reconnect_min_delay_sec: float = 1.0
    reconnect_max_delay_sec: float = 30.0

    def __post_init__(self) -> None:
        if not self.symbol.strip():
            raise ValueError("symbol không được để trống")
        if self.scale <= 0:
            raise ValueError("scale phải lớn hơn 0")
        if self.snapshot_limit <= 0:
            raise ValueError("snapshot_limit phải lớn hơn 0")
        if self.queue_maxsize <= 0:
            raise ValueError("queue_maxsize phải lớn hơn 0")
        if not self.depth_update_speed.strip():
            raise ValueError("depth_update_speed đang rỗng")

def load_config(path: str | Path = "config/settings.yaml") -> ExchangeConfig:
    with open(path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return ExchangeConfig(**raw)