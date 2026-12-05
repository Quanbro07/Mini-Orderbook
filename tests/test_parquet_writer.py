import asyncio
from datetime import datetime, timezone
import time
import polars as pl
import pytest

from src.features.model import FeatureRow
from src.storage.parquet_writer import ParquetFeatureWriter


def _make_row(event_time_ms: int, update_id: int, *, is_resync: bool = False) -> FeatureRow:
    return FeatureRow(
        event_time_ms=event_time_ms,
        local_time_ms=event_time_ms + 25,
        last_update_id=update_id,
        is_resync=is_resync,
        best_bid=44939.71,
        best_ask=44939.72,
        bid_qty_1=1.5,
        ask_qty_1=0.5,
        mid_price=44939.715,
        microprice=44939.7175,
        spread_bps=0.002225,
        obi_1=0.5,
        obi_5=0.3,
        obi_10=0.2,
        ofi_1=0.0 if is_resync else 1.25,
    )


def test_init_validates_arguments(tmp_path) -> None:
    with pytest.raises(ValueError):
        ParquetFeatureWriter(base_dir=tmp_path, symbol="BTCUSDT", batch_size=0)
    with pytest.raises(ValueError):
        ParquetFeatureWriter(base_dir=tmp_path, symbol="BTCUSDT", batch_size=10, flush_interval_sec=0)
    with pytest.raises(ValueError):
        ParquetFeatureWriter(base_dir=tmp_path, symbol="   ", batch_size=10)


def test_flush_empty_buffer_returns_none(tmp_path) -> None:
    writer = ParquetFeatureWriter(base_dir=tmp_path, symbol="BTCUSDT", batch_size=10)
    assert asyncio.run(writer.flush()) is None


def test_batch_size_trigger_and_hive_parquet_roundtrip(tmp_path) -> None:
    writer = ParquetFeatureWriter(base_dir=tmp_path, symbol="btcusdt", batch_size=3, flush_interval_sec=60.0)
    base_ts = int(datetime(2026, 12, 5, 8, 30, 0, tzinfo=timezone.utc).timestamp() * 1000)

    assert writer.add_and_check_flush(_make_row(base_ts, 1, is_resync=True)) is False
    assert writer.add_and_check_flush(_make_row(base_ts + 100, 2)) is False
    assert writer.add_and_check_flush(_make_row(base_ts + 200, 3)) is True

    out_path = asyncio.run(writer.flush())
    assert out_path is not None
    assert out_path.exists()

    # Kiểm tra đúng đường dẫn Hive partition theo giờ UTC
    expected_dir = tmp_path / "symbol=BTCUSDT" / "date=2026-12-05" / "hour=08"
    assert out_path.parent == expected_dir
    assert out_path.name == f"part_{base_ts}_{base_ts + 200}.parquet"

    # Không sót file tạm .tmp nào
    tmp_files = list(expected_dir.glob("*.tmp"))
    assert tmp_files == []

    # Đọc ngược lại bằng Polars và kiểm tra dữ liệu khớp 100%
    df = pl.read_parquet(out_path)
    assert df.height == 3
    assert df["event_time_ms"].to_list() == [base_ts, base_ts + 100, base_ts + 200]
    assert df["is_resync"].to_list() == [True, False, False]
    assert df["ofi_1"].to_list() == pytest.approx([0.0, 1.25, 1.25])

    # Buffer đã được tráo rỗng sau flush
    assert asyncio.run(writer.flush()) is None


def test_time_interval_triggers_flush(tmp_path) -> None:
    writer = ParquetFeatureWriter(base_dir=tmp_path, symbol="BTCUSDT", batch_size=100, flush_interval_sec=0.05)
    base_ts = int(datetime(2026, 12, 5, 8, 30, 0, tzinfo=timezone.utc).timestamp() * 1000)

    assert writer.add_and_check_flush(_make_row(base_ts, 1)) is False
    time.sleep(0.06)
    assert writer.add_and_check_flush(_make_row(base_ts + 100, 2)) is True


def test_close_flushes_remaining_partial_batch(tmp_path) -> None:
    writer = ParquetFeatureWriter(base_dir=tmp_path, symbol="BTCUSDT", batch_size=500, flush_interval_sec=60.0)
    base_ts = int(datetime(2026, 12, 5, 9, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    assert writer.add_and_check_flush(_make_row(base_ts, 10, is_resync=True)) is False
    assert writer.add_and_check_flush(_make_row(base_ts + 100, 11)) is False

    out_path = asyncio.run(writer.close())
    assert out_path is not None and out_path.exists()
    assert pl.read_parquet(out_path).height == 2
    assert asyncio.run(writer.close()) is None