import asyncio
from pathlib import Path

from src.config import load_config  # Giữ nguyên hàm load config hiện tại của bạn
from src.connector.binance_spot import BinanceSpotConnector
from src.connector.sync import OrderbookSyncManager
from src.features.extractor import MicrostructureExtractor
from src.orderbook.model import OrderbookDiff
from src.orderbook.Orderbook import LocalOrderbook
from src.storage.parquet_writer import ParquetFeatureWriter


async def main() -> None:
    config = load_config("config/settings.yaml")

    orderbook = LocalOrderbook(symbol=config.symbol)
    connector = BinanceSpotConnector(config=config)
    extractor = MicrostructureExtractor(scale=config.scale)
    writer = ParquetFeatureWriter(
        base_dir=Path("data/features"),
        symbol=config.symbol,
        batch_size=500,
        flush_interval_sec=60.0,
    )

    # Giữ reference tới các task flush nền để tránh bị GC thu hồi giữa chừng
    pending_flush_tasks: set[asyncio.Task[None]] = set()
    tick_count = 0

    async def _flush_and_log() -> None:
        path = await writer.flush()
        if path is not None:
            print(f"[STORAGE] Flushed -> {path}")

    def on_reset() -> None:
        extractor.reset()
        print("[SYNC] Orderbook & FeatureExtractor reset for resync")

    def on_update(book: LocalOrderbook, diff: OrderbookDiff) -> None:
        nonlocal tick_count
        row = extractor.extract(
            orderbook=book,
            event_time_ms=diff.exchange_time_ms,
            local_time_ms=diff.local_time_ms,
        )
        if row is None:
            return

        tick_count += 1
        if writer.add_and_check_flush(row):
            task = asyncio.create_task(_flush_and_log())
            pending_flush_tasks.add(task)
            task.add_done_callback(pending_flush_tasks.discard)

        # In gọn mỗi 10 tick (~1 giây) để terminal dễ nhìn
        if tick_count % 10 == 0 or row.is_resync:
            lat_ms = row.local_time_ms - row.event_time_ms
            print(
                f"[u={row.last_update_id}] MID {row.mid_price:,.2f} | "
                f"MICRO {row.microprice:,.2f} | SPREAD {row.spread_bps:.4f}bps | "
                f"OBI1 {row.obi_1:+.2f} | OFI1 {row.ofi_1:+.4f} | LAT {lat_ms:+d}ms"
            )

    manager = OrderbookSyncManager(
        connector=connector,
        orderbook=orderbook,
        on_update=on_update,
        on_reset=on_reset,
    )

    try:
        await manager.run()
    finally:
        # Đợi các task flush đang chạy nền hoàn tất rồi xả nốt phần dư trên RAM
        if pending_flush_tasks:
            await asyncio.gather(*pending_flush_tasks, return_exceptions=True)
        final_path = await writer.close()
        if final_path is not None:
            print(f"[STORAGE] Final flush -> {final_path}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[MAIN] Stopped cleanly.")