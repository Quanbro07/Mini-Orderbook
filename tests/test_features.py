import pytest

from src.features.extractor import MicrostructureExtractor
from src.features.model import FeatureRow
from src.orderbook.model import PriceLevel


class FakeOrderbook:
    """Stub tối giản thay cho LocalOrderbook để test độc lập MicrostructureExtractor."""

    def __init__(
        self,
        bids: list[PriceLevel],
        asks: list[PriceLevel],
        *,
        is_ready: bool = True,
        last_update_id: int | None = 1000,
    ) -> None:
        self._bids = bids
        self._asks = asks
        self._is_ready = is_ready
        self._last_update_id = last_update_id

    @property
    def is_ready(self) -> bool:
        return self._is_ready

    @property
    def last_update_id(self) -> int | None:
        return self._last_update_id

    def get_top_levels(self, depth: int) -> tuple[list[PriceLevel], list[PriceLevel]]:
        return self._bids[:depth], self._asks[:depth]


def test_init_rejects_non_positive_scale() -> None:
    with pytest.raises(ValueError):
        MicrostructureExtractor(scale=0)
    with pytest.raises(ValueError):
        MicrostructureExtractor(scale=-100)


def test_extract_returns_none_when_orderbook_not_ready() -> None:
    extractor = MicrostructureExtractor(scale=100)
    book = FakeOrderbook(
        bids=[PriceLevel(10000, 900)],
        asks=[PriceLevel(10010, 100)],
        is_ready=False,
    )

    assert extractor.extract(book, event_time_ms=1000, local_time_ms=1020) is None


def test_extract_returns_none_when_one_side_empty() -> None:
    extractor = MicrostructureExtractor(scale=100)
    empty_bid_book = FakeOrderbook(bids=[], asks=[PriceLevel(10010, 100)])
    empty_ask_book = FakeOrderbook(bids=[PriceLevel(10000, 900)], asks=[])

    assert extractor.extract(empty_bid_book, 1000, 1020) is None
    assert extractor.extract(empty_ask_book, 1000, 1020) is None


def test_first_tick_sets_resync_and_computes_static_features() -> None:
    # Bid: 100.00 (9.0 BTC), Ask: 100.10 (1.0 BTC) với scale=100
    extractor = MicrostructureExtractor(scale=100)
    book = FakeOrderbook(
        bids=[PriceLevel(10000, 900)],
        asks=[PriceLevel(10010, 100)],
        last_update_id=1001,
    )

    row = extractor.extract(book, event_time_ms=1700000000100, local_time_ms=1700000000125)

    assert isinstance(row, FeatureRow)
    assert row.event_time_ms == 1700000000100
    assert row.local_time_ms == 1700000000125
    assert row.last_update_id == 1001
    assert row.is_resync is True
    assert row.ofi_1 == 0.0

    assert row.best_bid == pytest.approx(100.00)
    assert row.best_ask == pytest.approx(100.10)
    assert row.bid_qty_1 == pytest.approx(9.0)
    assert row.ask_qty_1 == pytest.approx(1.0)
    assert row.mid_price == pytest.approx(100.05)
    # Kiểm chứng nhân chéo: (100.00*1 + 100.10*9) / 10 = 100.09
    assert row.microprice == pytest.approx(100.09)
    assert row.spread_bps == pytest.approx((0.10 / 100.05) * 10_000)
    assert row.obi_1 == pytest.approx(0.8)


def test_obi_multiple_depths_with_unequal_book_lengths() -> None:
    extractor = MicrostructureExtractor(scale=100)
    # 10 tầng Bid (mỗi tầng 100), chỉ 3 tầng Ask (mỗi tầng 100)
    bids = [PriceLevel(10000 - i, 100) for i in range(10)]
    asks = [PriceLevel(10010 + i, 100) for i in range(3)]

    obi_1, obi_5, obi_10 = extractor.extract_obi(bids, asks)

    assert obi_1 == pytest.approx(0.0)          # (100 - 100) / 200
    assert obi_5 == pytest.approx(0.25)         # (500 - 300) / 800
    assert obi_10 == pytest.approx(700 / 1300)  # (1000 - 300) / 1300


def test_extract_obi_empty_raises_value_error() -> None:
    extractor = MicrostructureExtractor(scale=100)
    level = [PriceLevel(10000, 100)]

    with pytest.raises(ValueError):
        extractor.extract_obi([], level)
    with pytest.raises(ValueError):
        extractor.extract_obi(level, [])


def test_ofi_same_price_volume_changes() -> None:
    extractor = MicrostructureExtractor(scale=100)
    book1 = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10010, 500)], last_update_id=1)
    book2 = FakeOrderbook([PriceLevel(10000, 1200)], [PriceLevel(10010, 400)], last_update_id=2)

    row1 = extractor.extract(book1, 1000, 1010)
    row2 = extractor.extract(book2, 1100, 1110)

    assert row1 is not None and row1.is_resync is True and row1.ofi_1 == 0.0
    # delta_bid = +300, delta_ask = -100 => (300 - (-100)) / 100 = +4.0
    assert row2 is not None and row2.is_resync is False
    assert row2.ofi_1 == pytest.approx(4.0)


def test_ofi_bid_price_up_and_down() -> None:
    extractor = MicrostructureExtractor(scale=100)
    t1 = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10010, 500)], last_update_id=1)
    t2 = FakeOrderbook([PriceLevel(10005, 600)], [PriceLevel(10010, 500)], last_update_id=2)
    t3 = FakeOrderbook([PriceLevel(9995, 200)], [PriceLevel(10010, 500)], last_update_id=3)

    extractor.extract(t1, 1000, 1010)
    row_up = extractor.extract(t2, 1100, 1110)
    row_down = extractor.extract(t3, 1200, 1210)

    assert row_up is not None and row_up.ofi_1 == pytest.approx(6.0)
    assert row_down is not None and row_down.ofi_1 == pytest.approx(-6.0)


def test_ofi_ask_price_up_and_down() -> None:
    extractor = MicrostructureExtractor(scale=100)
    t1 = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10010, 500)], last_update_id=1)
    t2 = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10020, 800)], last_update_id=2)
    t3 = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10015, 400)], last_update_id=3)

    extractor.extract(t1, 1000, 1010)
    row_ask_up = extractor.extract(t2, 1100, 1110)
    row_ask_down = extractor.extract(t3, 1200, 1210)

    # Ask tăng: tường cũ 500 bị quét => delta_ask = -500 => OFI = +5.0
    assert row_ask_up is not None and row_ask_up.ofi_1 == pytest.approx(5.0)
    # Ask giảm: tường mới 400 chen xuống => delta_ask = +400 => OFI = -4.0
    assert row_ask_down is not None and row_ask_down.ofi_1 == pytest.approx(-4.0)


def test_reset_clears_ofi_state_on_resync() -> None:
    extractor = MicrostructureExtractor(scale=100)
    before_drop = FakeOrderbook([PriceLevel(10000, 900)], [PriceLevel(10010, 500)], last_update_id=1)
    after_resync = FakeOrderbook([PriceLevel(15000, 300)], [PriceLevel(15010, 300)], last_update_id=500)
    next_tick = FakeOrderbook([PriceLevel(15000, 450)], [PriceLevel(15010, 300)], last_update_id=501)

    extractor.extract(before_drop, 1000, 1010)
    extractor.reset()

    row_resync = extractor.extract(after_resync, 11000, 11010)
    row_next = extractor.extract(next_tick, 11100, 11110)

    assert row_resync is not None
    assert row_resync.is_resync is True
    assert row_resync.ofi_1 == 0.0

    assert row_next is not None
    assert row_next.is_resync is False
    assert row_next.ofi_1 == pytest.approx(1.5)


def test_invalid_tick_does_not_corrupt_ofi_state() -> None:
    extractor = MicrostructureExtractor(scale=100)
    t1 = FakeOrderbook([PriceLevel(10000, 500)], [PriceLevel(10010, 500)], last_update_id=1)
    bad_tick = FakeOrderbook([PriceLevel(10000, 500)], [PriceLevel(10010, 500)], is_ready=False, last_update_id=2)
    t3 = FakeOrderbook([PriceLevel(10000, 700)], [PriceLevel(10010, 500)], last_update_id=3)

    extractor.extract(t1, 1000, 1010)
    assert extractor.extract(bad_tick, 1050, 1060) is None

    row3 = extractor.extract(t3, 1100, 1110)
    assert row3 is not None
    assert row3.is_resync is False
    assert row3.ofi_1 == pytest.approx(2.0)