import pytest
# Chỉnh lại đường dẫn import cho khớp tên file trong src/orderbook/ của bạn
from src.orderbook.model import (
    DiffApplyResult,
    OrderbookDiff,
    OrderbookSnapshot,
    PriceLevel,
)

from src.orderbook.Orderbook import LocalOrderbook


# =====================================================================
# Helpers tạo dữ liệu nhanh cho test (giá & khối lượng đã scale sang int)
# =====================================================================

def make_snapshot(
    last_update_id: int = 100,
    local_time_ms: int = 1_700_000_000_000,
    bids: list[tuple[int, int]] | None = None,
    asks: list[tuple[int, int]] | None = None,
) -> OrderbookSnapshot:
    default_bids = [(100, 10), (99, 20), (98, 30)]
    default_asks = [(101, 15), (102, 25), (103, 35)]
    return OrderbookSnapshot(
        final_update_id=last_update_id,
        local_time_ms=local_time_ms,
        bids=[PriceLevel(p, q) for p, q in (default_bids if bids is None else bids)],
        asks=[PriceLevel(p, q) for p, q in (default_asks if asks is None else asks)],
    )


def make_diff(
    first_update_id: int = 101,
    final_update_id: int = 102,
    exchange_time_ms: int = 1_700_000_000_100,
    local_time_ms: int = 1_700_000_000_120,
    bids: list[tuple[int, int]] | None = None,
    asks: list[tuple[int, int]] | None = None,
) -> OrderbookDiff:
    return OrderbookDiff(
        first_update_id=first_update_id,
        final_update_id=final_update_id,
        exchange_time_ms=exchange_time_ms,
        local_time_ms=local_time_ms,
        bids=[] if bids is None else [PriceLevel(p, q) for p, q in bids],
        asks=[] if asks is None else [PriceLevel(p, q) for p, q in asks],
    )


@pytest.fixture
def synced_book() -> LocalOrderbook:
    """Sổ lệnh đã nạp sẵn Snapshot chuẩn: Bids [100, 99, 98], Asks [101, 102, 103], ID=100."""
    book = LocalOrderbook("ethusdt")
    book.apply_snapshot(make_snapshot())
    return book


# =====================================================================
# 1. KHỞI TẠO & CẤU HÌNH (__init__)
# =====================================================================

class TestInitialization:
    def test_valid_init_normalizes_symbol_and_default_scale(self):
        book = LocalOrderbook("  ethusdt  ")
        assert book.symbol == "ETHUSDT"
        assert book.scale == 100_000_000
        assert book.is_ready() is False
        assert book.get_best_bid() is None
        assert book.get_best_ask() is None
        assert book.get_top_levels(5) == ([], [])

    def test_valid_init_custom_scale(self):
        book = LocalOrderbook("btcusdt", scale=1_000)
        assert book.symbol == "BTCUSDT"
        assert book.scale == 1_000

    @pytest.mark.parametrize("bad_scale", [0, -1, -100_000_000])
    def test_invalid_scale_raises(self, bad_scale: int):
        with pytest.raises(ValueError):
            LocalOrderbook("ETHUSDT", scale=bad_scale)

    @pytest.mark.parametrize("bad_symbol", ["", "   ", "\t\n"])
    def test_invalid_symbol_raises(self, bad_symbol: str):
        with pytest.raises(ValueError):
            LocalOrderbook(bad_symbol)


# =====================================================================
# 2. NẠP SNAPSHOT & TÍNH NGUYÊN TỬ (apply_snapshot)
# =====================================================================

class TestApplySnapshot:
    def test_unsorted_and_unequal_lengths_are_sorted_properly(self):
        book = LocalOrderbook("ETHUSDT")
        snap = make_snapshot(
            bids=[(98, 30), (100, 10), (99, 20), (95, 5)],
            asks=[(103, 35), (101, 15)],
        )
        book.apply_snapshot(snap)

        assert book.is_ready() is True
        assert book.get_best_bid() == PriceLevel(100, 10)
        assert book.get_best_ask() == PriceLevel(101, 15)

        top_bids, top_asks = book.get_top_levels(10)
        assert top_bids == [
            PriceLevel(100, 10),
            PriceLevel(99, 20),
            PriceLevel(98, 30),
            PriceLevel(95, 5),
        ]
        assert top_asks == [
            PriceLevel(101, 15),
            PriceLevel(103, 35),
        ]

    def test_zero_quantity_levels_in_snapshot_are_ignored(self):
        book = LocalOrderbook("ETHUSDT")
        snap = make_snapshot(
            bids=[(100, 0), (99, 20)],
            asks=[(101, 0), (102, 25)],
        )
        book.apply_snapshot(snap)

        assert book.get_best_bid() == PriceLevel(99, 20)
        assert book.get_best_ask() == PriceLevel(102, 25)
        assert book.get_top_levels(5) == ([PriceLevel(99, 20)], [PriceLevel(102, 25)])

    def test_reapplying_snapshot_replaces_old_levels_completely(self, synced_book: LocalOrderbook):
        new_snap = make_snapshot(
            last_update_id=500,
            bids=[(200, 5)],
            asks=[(201, 8)],
        )
        synced_book.apply_snapshot(new_snap)

        assert synced_book.is_ready() is True
        assert synced_book.get_top_levels(10) == ([PriceLevel(200, 5)], [PriceLevel(201, 8)])

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"last_update_id": -1},
            {"local_time_ms": -1},
            {"bids": []},
            {"asks": []},
            {"bids": [(100, 0), (99, 0)]},          # Toàn bộ bid vol=0 -> rỗng sau khi lọc
            {"asks": [(101, 0), (102, 0)]},         # Toàn bộ ask vol=0 -> rỗng sau khi lọc
            {"bids": [(0, 10)]},                    # Giá = 0
            {"bids": [(-5, 10)]},                   # Giá âm
            {"asks": [(0, 10)]},                    # Giá = 0
            {"asks": [(-5, 10)]},                   # Giá âm
            {"bids": [(100, -1)]},                  # Khối lượng âm
            {"asks": [(101, -1)]},                  # Khối lượng âm
            {"bids": [(102, 10)], "asks": [(101, 10)]},  # Crossed: Best Bid > Best Ask
            {"bids": [(101, 10)], "asks": [(101, 10)]},  # Locked: Best Bid == Best Ask
            # Bẫy so sánh tuple: giá bằng nhau nhưng qty bid < qty ask
            {"bids": [(101, 5)], "asks": [(101, 50)]},
        ],
    )
    def test_invalid_snapshot_raises_value_error(self, kwargs: dict):
        book = LocalOrderbook("ETHUSDT")
        with pytest.raises(ValueError):
            book.apply_snapshot(make_snapshot(**kwargs))
        assert book.is_ready() is False

    @pytest.mark.parametrize(
        "bad_snapshot",
        [
            # Lỗi xảy ra ở phần tử thứ 2 của mảng bids
            make_snapshot(last_update_id=200, bids=[(200, 10), (0, 5)], asks=[(201, 10)]),
            # Sổ bị chéo sau khi nạp xong cả hai phía
            make_snapshot(last_update_id=200, bids=[(205, 10)], asks=[(201, 10)]),
            # lastUpdateId âm dù giá/khối lượng đều hợp lệ
            make_snapshot(last_update_id=-10, bids=[(200, 10)], asks=[(201, 10)]),
        ],
    )
    def test_failed_snapshot_preserves_previous_valid_state_atomically(
        self, synced_book: LocalOrderbook, bad_snapshot: OrderbookSnapshot
    ):
        before_levels = synced_book.get_top_levels(10)

        with pytest.raises(ValueError):
            synced_book.apply_snapshot(bad_snapshot)

        # Sổ lệnh cũ vẫn nguyên vẹn, không bị ghi dở dang
        assert synced_book.is_ready() is True
        assert synced_book.get_top_levels(10) == before_levels

        # Mốc ID cũ (100) vẫn nguyên vẹn -> diff bắc cầu từ 101 vẫn áp dụng được
        res = synced_book.apply_diff(make_diff(first_update_id=101, final_update_id=101))
        assert res == DiffApplyResult.APPLIED


# =====================================================================
# 3. TRUY VẤN CHỈ ĐỌC & RESET (get_top_levels, reset)
# =====================================================================

class TestReadQueriesAndReset:
    def test_get_top_levels_respects_depth_and_returns_defensive_copy(
        self, synced_book: LocalOrderbook
    ):
        bids, asks = synced_book.get_top_levels(2)
        assert bids == [PriceLevel(100, 10), PriceLevel(99, 20)]
        assert asks == [PriceLevel(101, 15), PriceLevel(102, 25)]

        # Thử sửa trực tiếp list trả về không được làm hỏng sổ nội bộ
        bids.clear()
        asks.append(PriceLevel(999, 999))
        assert synced_book.get_top_levels(2) == (
            [PriceLevel(100, 10), PriceLevel(99, 20)],
            [PriceLevel(101, 15), PriceLevel(102, 25)],
        )

    def test_get_top_levels_depth_larger_than_book(self, synced_book: LocalOrderbook):
        bids, asks = synced_book.get_top_levels(50)
        assert len(bids) == 3
        assert len(asks) == 3

    @pytest.mark.parametrize("bad_depth", [0, -1, -10])
    def test_get_top_levels_invalid_depth_raises(self, synced_book: LocalOrderbook, bad_depth: int):
        with pytest.raises(ValueError):
            synced_book.get_top_levels(bad_depth)

        empty_book = LocalOrderbook("ETHUSDT")
        with pytest.raises(ValueError):
            empty_book.get_top_levels(bad_depth)

    def test_reset_clears_state_but_preserves_config_and_is_idempotent(
        self, synced_book: LocalOrderbook
    ):
        synced_book.reset()
        synced_book.reset()  # Gọi lặp lại không lỗi

        assert synced_book.symbol == "ETHUSDT"
        assert synced_book.scale == 100_000_000
        assert synced_book.is_ready() is False
        assert synced_book.get_best_bid() is None
        assert synced_book.get_best_ask() is None
        assert synced_book.get_top_levels(5) == ([], [])

        # Diff gửi vào sau reset phải bị chặn
        assert synced_book.apply_diff(make_diff()) == DiffApplyResult.NOT_SYNCED

        # Nạp lại snapshot mới hoạt động bình thường
        synced_book.apply_snapshot(make_snapshot(last_update_id=300))
        assert synced_book.is_ready() is True


# =====================================================================
# 4. CẬP NHẬT DIFF: TRẠNG THÁI, VALIDATION & CHUỖI ID (apply_diff)
# =====================================================================

class TestApplyDiffProtocol:
    def test_diff_before_snapshot_returns_not_synced(self):
        book = LocalOrderbook("ETHUSDT")
        assert book.apply_diff(make_diff()) == DiffApplyResult.NOT_SYNCED
        assert book.is_ready() is False

    @pytest.mark.parametrize(
        "bad_diff",
        [
            make_diff(first_update_id=-1, final_update_id=101),
            make_diff(first_update_id=101, final_update_id=-1),
            make_diff(first_update_id=105, final_update_id=102),      # U > u
            make_diff(exchange_time_ms=-1),
            make_diff(local_time_ms=-1),
            make_diff(asks=[(0, 10)]),                                # Giá ask = 0
            make_diff(asks=[(-1, 10)]),                               # Giá ask âm
            make_diff(asks=[(101, -5)]),                              # Vol ask âm
            make_diff(bids=[(100, 10), (0, 5)]),                      # Phần tử thứ 2 lỗi
            make_diff(bids=[(100, 10), (99, -1)]),                    # Phần tử thứ 2 vol âm
        ],
    )
    def test_invalid_diff_locks_book_as_desynced(
        self, synced_book: LocalOrderbook, bad_diff: OrderbookDiff
    ):
        assert synced_book.apply_diff(bad_diff) == DiffApplyResult.INVALID_DATA
        assert synced_book.is_ready() is False
        # Các gói hợp lệ phía sau cũng phải bị chặn cho tới khi resync
        assert synced_book.apply_diff(make_diff(101, 101)) == DiffApplyResult.NOT_SYNCED

    def test_single_event_diff_where_U_equals_u_is_valid(self, synced_book: LocalOrderbook):
        res = synced_book.apply_diff(
            make_diff(first_update_id=101, final_update_id=101, bids=[(100, 99)])
        )
        assert res == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(100, 99)

    def test_empty_bids_or_asks_or_both_are_valid_and_advance_sequence(
        self, synced_book: LocalOrderbook
    ):
        # Chỉ có asks, bids rỗng
        assert synced_book.apply_diff(
            make_diff(101, 102, bids=[], asks=[(101, 50)])
        ) == DiffApplyResult.APPLIED
        assert synced_book.get_best_ask() == PriceLevel(101, 50)

        # Chỉ có bids, asks rỗng
        assert synced_book.apply_diff(
            make_diff(103, 103, bids=[(100, 60)], asks=[])
        ) == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(100, 60)

        # Cả hai đều rỗng nhưng ID vẫn tịnh tiến lên 105
        assert synced_book.apply_diff(
            make_diff(104, 105, bids=[], asks=[])
        ) == DiffApplyResult.APPLIED

        # Gói tiếp theo nối đúng 106 phải thành công
        assert synced_book.apply_diff(
            make_diff(106, 106, bids=[(100, 70)])
        ) == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(100, 70)

    def test_stale_events_after_snapshot_are_ignored_without_consuming_bridge(
        self, synced_book: LocalOrderbook
    ):
        # Gói cũ u < 100 và u == 100 đều bị bỏ qua an toàn
        assert synced_book.apply_diff(
            make_diff(90, 95, bids=[(100, 999)])
        ) == DiffApplyResult.IGNORED_STALE
        assert synced_book.apply_diff(
            make_diff(96, 100, asks=[(101, 999)])
        ) == DiffApplyResult.IGNORED_STALE

        # Sổ lệnh không bị thay đổi
        assert synced_book.get_best_bid() == PriceLevel(100, 10)
        assert synced_book.get_best_ask() == PriceLevel(101, 15)

        # Gói đầu tiên bắc cầu qua 101 (U=98 <= 101 <= u=105) vẫn phải được chấp nhận
        assert synced_book.apply_diff(
            make_diff(98, 105, bids=[(100, 42)])
        ) == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(100, 42)

    @pytest.mark.parametrize(
        "first_id,final_id",
        [
            (95, 101),   # Biên trên chạm đúng snapshot_id + 1
            (95, 105),   # Bắc cầu qua giữa
            (101, 101),  # Trùng khít đúng 1 sự kiện
            (101, 105),  # Biên dưới chạm đúng snapshot_id + 1
        ],
    )
    def test_first_diff_bridging_boundary_cases(
        self, synced_book: LocalOrderbook, first_id: int, final_id: int
    ):
        assert synced_book.apply_diff(make_diff(first_id, final_id)) == DiffApplyResult.APPLIED

    def test_gap_on_first_diff_triggers_desynced(self, synced_book: LocalOrderbook):
        # Mốc snapshot là 100 -> kỳ vọng bắc qua 101 nhưng gói đầu bắt đầu từ 102
        assert synced_book.apply_diff(
            make_diff(102, 105, bids=[(100, 999)])
        ) == DiffApplyResult.GAP_DETECTED
        assert synced_book.is_ready() is False
        assert synced_book.apply_diff(make_diff(106, 107)) == DiffApplyResult.NOT_SYNCED

    def test_subsequent_diffs_enforce_strict_continuity(self, synced_book: LocalOrderbook):
        # Gói đầu bắc cầu thành công -> mốc mới là 105
        assert synced_book.apply_diff(make_diff(99, 105)) == DiffApplyResult.APPLIED

        # Gói cũ đến trễ giữa chừng (u <= 105) vẫn bỏ qua êm đẹp
        assert synced_book.apply_diff(make_diff(102, 105)) == DiffApplyResult.IGNORED_STALE
        assert synced_book.is_ready() is True

        # Gói nối tiếp đúng U == 106 -> thành công, mốc mới là 110
        assert synced_book.apply_diff(make_diff(106, 110)) == DiffApplyResult.APPLIED

        # Gói chồng lấn ID (U=109 <= 110 < u=112) phải bị từ chối ở pha nối tiếp
        assert synced_book.apply_diff(make_diff(109, 112)) == DiffApplyResult.GAP_DETECTED
        assert synced_book.is_ready() is False

    def test_gap_on_subsequent_diff_triggers_desynced(self, synced_book: LocalOrderbook):
        assert synced_book.apply_diff(make_diff(101, 105)) == DiffApplyResult.APPLIED
        # Nhảy cóc từ 105 lên 107 (mất 106)
        assert synced_book.apply_diff(make_diff(107, 110)) == DiffApplyResult.GAP_DETECTED
        assert synced_book.is_ready() is False


# =====================================================================
# 5. BIẾN ĐỔI MỨC GIÁ & BẤT BIẾN THỊ TRƯỜNG (Price Mutations & Invariants)
# =====================================================================

class TestPriceMutationsAndInvariants:
    def test_insert_update_overwrite_and_delete_levels(self, synced_book: LocalOrderbook):
        # Ban đầu: Bids [100:10, 99:20, 98:30], Asks [101:15, 102:25, 103:35]
        res = synced_book.apply_diff(
            make_diff(
                101,
                102,
                bids=[
                    (99, 55),     # Cập nhật ghi đè (không cộng dồn thành 75)
                    (97, 40),     # Chèn mức giá mới ở sâu hơn
                    (100, 0),     # Xóa Best Bid hiện tại -> 99 phải đôn lên làm Best Bid
                    (50, 0),      # Xóa mức giá chưa từng tồn tại -> không lỗi
                ],
                asks=[
                    (101, 0),     # Xóa Best Ask hiện tại -> 102 đôn lên
                    (104, 60),    # Chèn mức giá mới
                    (999, 0),     # Xóa mức giá chưa từng tồn tại -> không lỗi
                ],
            )
        )
        assert res == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(99, 55)
        assert synced_book.get_best_ask() == PriceLevel(102, 25)
        assert synced_book.get_top_levels(10) == (
            [PriceLevel(99, 55), PriceLevel(98, 30), PriceLevel(97, 40)],
            [PriceLevel(102, 25), PriceLevel(103, 35), PriceLevel(104, 60)],
        )

    def test_simultaneous_price_sweep_up_and_down_does_not_false_cross(
        self, synced_book: LocalOrderbook
    ):
        # Quét giá lên: chèn Bid mới ở 101 (bằng Ask cũ) đồng thời xóa Ask 101 trong CÙNG gói diff
        res_up = synced_book.apply_diff(
            make_diff(101, 102, bids=[(101, 12)], asks=[(101, 0)])
        )
        assert res_up == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(101, 12)
        assert synced_book.get_best_ask() == PriceLevel(102, 25)

        # Quét giá xuống: chèn Ask mới ở 100 (thấp hơn Bid 101 cũ) đồng thời xóa Bid 101 & 100
        res_down = synced_book.apply_diff(
            make_diff(103, 104, bids=[(101, 0), (100, 0)], asks=[(100, 8)])
        )
        assert res_down == DiffApplyResult.APPLIED
        assert synced_book.get_best_bid() == PriceLevel(99, 20)
        assert synced_book.get_best_ask() == PriceLevel(100, 8)

    @pytest.mark.parametrize(
        "bids,asks",
        [
            ([(102, 10)], []),            # Crossed thực sự: Best Bid 102 > Best Ask 101
            ([], [(99, 10)]),             # Crossed thực sự: Best Ask 99 < Best Bid 100
            ([(101, 5)], []),             # Locked thực sự: 101 == 101 (kể cả qty 5 < 15)
            ([], [(100, 50)]),            # Locked thực sự: 100 == 100
            ([(100, 0), (99, 0), (98, 0)], []),  # Xóa sạch toàn bộ phía Bid
            ([], [(101, 0), (102, 0), (103, 0)]),  # Xóa sạch toàn bộ phía Ask
        ],
    )
    def test_broken_invariants_after_diff_trigger_crossed_book(
        self, synced_book: LocalOrderbook, bids: list, asks: list
    ):
        res = synced_book.apply_diff(make_diff(101, 101, bids=bids, asks=asks))
        assert res == DiffApplyResult.CROSSED_BOOK
        assert synced_book.is_ready() is False
        assert synced_book.get_best_bid() is None
        assert synced_book.get_best_ask() is None
        assert synced_book.apply_diff(make_diff(102, 102)) == DiffApplyResult.NOT_SYNCED


# =====================================================================
# 6. KỊCH BẢN VÒNG ĐỜI ĐẦY ĐỦ: SYNC -> LỖI -> RESET -> RESYNC
# =====================================================================

class TestFullLifecycleRecovery:
    def test_full_resync_lifecycle_end_to_end(self):
        book = LocalOrderbook("btcusdt")

        # 1. Chưa nạp snapshot
        assert book.apply_diff(make_diff(1, 5)) == DiffApplyResult.NOT_SYNCED

        # 2. Nạp snapshot lần 1 (ID=100)
        book.apply_snapshot(make_snapshot(last_update_id=100))
        assert book.is_ready() is True

        # 3. Nhận tin cũ -> gói bắc cầu -> gói nối tiếp
        assert book.apply_diff(make_diff(95, 100)) == DiffApplyResult.IGNORED_STALE
        assert book.apply_diff(make_diff(98, 103, bids=[(100, 50)])) == DiffApplyResult.APPLIED
        assert book.apply_diff(make_diff(104, 105, asks=[(101, 20)])) == DiffApplyResult.APPLIED

        # 4. Gặp sự cố rớt gói tin -> DESYNCED -> mọi gói sau bị chặn
        assert book.apply_diff(make_diff(108, 110)) == DiffApplyResult.GAP_DETECTED
        assert book.is_ready() is False
        assert book.apply_diff(make_diff(111, 112)) == DiffApplyResult.NOT_SYNCED

        # 5. Tầng điều phối gọi reset và nạp snapshot mới (ID=200)
        book.reset()
        assert book.is_ready() is False
        book.apply_snapshot(
            make_snapshot(
                last_update_id=200,
                bids=[(500, 10), (499, 20)],
                asks=[(501, 15), (502, 25)],
            )
        )
        assert book.is_ready() is True

        # 6. Sau resync, cơ chế bắc cầu phải hoạt động lại từ đầu (U=198 <= 201 <= u=204)
        assert book.apply_diff(make_diff(195, 200)) == DiffApplyResult.IGNORED_STALE
        assert book.apply_diff(
            make_diff(198, 204, bids=[(500, 77)], asks=[(501, 0)])
        ) == DiffApplyResult.APPLIED
        assert book.apply_diff(
            make_diff(205, 205, asks=[(503, 99)])
        ) == DiffApplyResult.APPLIED

        assert book.get_top_levels(5) == (
            [PriceLevel(500, 77), PriceLevel(499, 20)],
            [PriceLevel(502, 25), PriceLevel(503, 99)],
        )