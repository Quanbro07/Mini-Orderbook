# Báo cáo Kỹ thuật & Thực nghiệm — Mini-Orderbook

Tài liệu này tổng kết cô đọng toàn bộ kiến trúc kỹ thuật, kết quả kiểm toán dữ liệu live và các phát hiện nghiên cứu định lượng từ dự án **Mini-Orderbook (`BTCUSDT` — Binance Spot)**.

---

## 1. Phạm vi & Tiến trình triển khai

Dự án được xây dựng khép kín qua 6 giai đoạn:

1. **Exchange Connector (`src/connector/`):** Kết nối REST snapshot & WebSocket diff stream của Binance Spot, chuẩn hóa giá/khối lượng sang số nguyên bằng `Decimal` (`scale = 10^8`) tránh sai số float.
2. **Local Orderbook (`src/orderbook/`):** State machine dùng `SortedDict`, kiểm tra nghiêm ngặt cầu nối khởi tạo `U <= lastUpdateId + 1 <= u`, tính liên tục `U == prev_u + 1`, và bất biến `best_bid < best_ask`.
3. **Sync Manager (`src/connector/sync.py`):** Mô hình Producer–Queue–Consumer (`asyncio.Queue`), tự động reconnect kèm backoff khi gặp gap/desync và gọi callback `on_reset` để đồng bộ hóa việc xóa trạng thái ở tầng Feature.
4. **Feature Engineering & Async Storage (`src/features/`, `src/storage/`):** Trích xuất 15 trường `FeatureRow` (`@dataclass(frozen=True, slots=True)`), gom lô trên RAM (`500` dòng hoặc `60s` theo `time.monotonic()`), xả bất đồng bộ qua `asyncio.to_thread` với cơ chế ghi tạm `.tmp` + `os.replace` nguyên tử theo Hive Partitioning UTC+0.
5. **Data Quality Audit (`scripts/audit_features.py`):** Công cụ CLI dùng Polars Lazy (`pl.scan_parquet`) kiểm định 6 nhóm bất biến dữ liệu và độ phủ theo giờ.
6. **Alpha Research & ML Baseline (`research/alpha_lab.ipynb`):** Tạo nhãn tương lai không Leakage, phân tích IC/Decile/Alpha Decay, huấn luyện & so sánh Out-of-Sample (`Single Feature`, `Ridge`, `LightGBM`, `ARIMA`, `ARIMAX`), và kiểm định chi phí giao dịch thực tế.

### Các quyết định kỹ thuật & bài học thực chiến

* **Ranh giới `int` vs `float`:** Giữ nguyên `int` trong lõi `LocalOrderbook` và toàn bộ phép so sánh giá của `OFI` (6 nhánh Cont–Kukanov–Stoikov), tránh tràn `int32` của NumPy bằng Python thuần + `itertools.accumulate`; chỉ chia `scale` thành `float` ở lớp vỏ `FeatureRow`.
* **Clock Skew vs Độ trễ thật:** Khi máy bị sleep hoặc NTP nhảy bậc, `local_time_ms - event_time_ms` có thể âm hoặc trôi dần theo giờ → luôn lưu cả hai mốc thời gian, đo chu kỳ flush bằng `time.monotonic()`, và theo dõi `median_lat_ms` theo từng giờ trong Audit.
* **An toàn trạng thái khi Resync:** Bắt buộc nối `on_reset` từ `OrderbookSyncManager` sang `MicrostructureExtractor.reset()` và kiểm tra đầu vào hợp lệ trước khi cập nhật state `_prev_*`, đảm bảo mọi tick đầu phiên/sau resync có `is_resync=True` và `ofi_1=0.0`.
* **Kiểm thử tự động (`tests/`):** 5 bộ test (`test_binance_spot`, `test_local_orderbook`, `test_features`, `test_parquet_writer`, `test_audit_features`) đạt **`104/104 passed`** (~`0.8s`).

---

## 2. Kết quả Kiểm toán Chất lượng Dữ liệu (Data Quality Audit)

Dữ liệu thu live trên cặp **`BTCUSDT`** tốc độ **`100ms`** liên tục ~5 giờ 39 phút (`2026-12-06 00:52:06 → 06:31:18 UTC`), tổng dung lượng **~14 MB** (~`2.3 MB/giờ`, ~`70 bytes/dòng` nhờ nén cột Parquet):

### 2.1. Tổng hợp 5 nhóm kiểm định tự động

| Nhóm Audit                 | Chỉ số đo được                                                                                                                                                                                          | Verdict |
| :-------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :------: |
| **Integrity**         | `203,500` dòng / `407` file `.parquet`, `0` file `.tmp`, `0` null / NaN / Inf                                                                                                                    | `PASS` |
| **Monotonicity**      | `0` trùng `last_update_id`, `0` lùi `event_time_ms`, `0` ID không tăng                                                                                                                          | `PASS` |
| **Gaps & Resync**     | `dt_median = 100 ms`, `dt_p99 = 101 ms`, `dt_max = 201 ms`, **`0` gap > 1s**, `resync_count = 1` (khởi động), `0` vi phạm `ofi_1 != 0`                                                | `PASS` |
| **Domain Invariants** | `0` giá/qty ≤ 0, `0` crossed/locked book, `0` OBI ngoài `[-1, 1]`, `0` microprice ngoài `[bid, ask]`; `spread_bps` p50 = `0.0023` (max `5.6361`), `ofi_1` p01/p99 = `-1.93 / +2.06` | `PASS` |
| **Latency**           | `min = 86 ms`, `p05 = 99 ms`, `p50 = 245 ms`, `p95 = 313 ms`, `max = 1,347 ms`, `0` độ trễ âm                                                                                                 | `PASS` |

### 2.2. Độ phủ theo từng giờ (UTC)

| Ngày (UTC) |          Giờ          | Số dòng | Resync | Median LAT (ms) | p95 LAT (ms) | Max Gap (ms) |
| :---------: | :---------------------: | :-------: | :----: | :-------------: | :----------: | :----------: |
| 2026-12-06 | `00` *(từ 00:52)* |   4,732   |   1   |      224.0      |    229.0    |     200     |
| 2026-12-06 |         `01`         |  36,000  |   0   |      238.0      |    254.0    |     164     |
| 2026-12-06 |         `02`         |  35,999  |   0   |      268.0      |    283.0    |     200     |
| 2026-12-06 |         `03`         |  36,000  |   0   |      297.0      |    314.0    |     175     |
| 2026-12-06 |         `04`         |  35,995  |   0   |      260.0      |    321.0    |     200     |
| 2026-12-06 |         `05`         |  35,991  |   0   |      131.0      |    171.0    |     201     |
| 2026-12-06 | `06` *(tới 06:31)* |  18,783  |   0   |      98.0      |    108.0    |     201     |

> **Nhận xét Audit:** Tỷ lệ bắt tick đạt **~99.99%** ngưỡng lý thuyết (`36,000` dòng/giờ ở `100ms`), không rớt mạng hay mất gói lớn nào. Biến thiên `median_lat_ms` (`224 → 297 → 98 ms`) cho thấy hiện tượng trôi nhẹ đồng hồ hệ thống / NTP điều chỉnh — nhấn mạnh tầm quan trọng của việc dùng `event_time_ms` từ sàn cho toàn bộ tính toán thời gian.

---

## 3. Phương pháp Nghiên cứu Alpha (Chống Data Leakage)

1. **Nhãn mục tiêu (`fwd_ret_Hs_bps`):** Tính biến động `mid_price` sau $H \in \{1\text{s}, 5\text{s}, 10\text{s}, 30\text{s}\}$ quy ra basis points ($1\text{ bps} = 0.01\%$) bằng `join_asof(strategy="forward", by="session_id", tolerance=2_000)` thay vì `.shift(-k)` để khớp đúng thời gian thực và chặn ghép xuyên qua ranh giới `is_resync` / gap > 5s.
2. **Đặc trưng dừng (Stationary Features — 12 cột):** Không đưa giá tuyệt đối (`mid_price`, `best_bid`, `best_ask`) vào ML. Giữ `obi_1/5/10`, `ofi_1`, `spread_bps` và bổ sung các đặc trưng thuần quá khứ/hiện tại:
   * `microprice_diff_bps = (microprice - mid_price) / mid_price * 10_000`
   * `log_qty_ratio = ln(bid_qty_1 / ask_qty_1)` *(giãn vùng cực đoan mà `obi_1` bị nén ở ±1)*
   * `obi_1_minus_5`, `obi_1_minus_10`
   * `ofi_sum_5` *(0.5s)*, `ofi_sum_10` *(1s)* và `past_ret_5_bps` *(0.5s quá khứ, tính trong `.over("session_id")`)*
3. **Chia tập dữ liệu chuẩn chuỗi thời gian:** Cắt `60% Train / 20% Val / 20% Test` theo trục thời gian, chèn vùng cách ly **Purge Gap** (`max(2 × HORIZON_MS, 5_000 ms)`) giữa các tập; `StandardScaler` chỉ `fit` trên `Train`.
4. **Kiểm định ARIMA/ARIMAX không chồng lấn:** Resample về đúng 1 tick/giây (chỉ giữ các cặp giây liền kề) để triệt tiêu rò rỉ nhãn chồng lấn (`overlapping target leakage`), dùng `.apply()` dự đoán 1-step-ahead trên Test với tham số cố định từ Train.

---

## 4. Kết quả Thực nghiệm Alpha & Machine Learning

### 4.1. Sức mạnh tín hiệu đơn lẻ & Alpha Decay (Spearman IC trên `203,500` dòng)

| Đặc trưng                                      |        `1s`        |   `5s`   |   `10s`   |        `30s`        | Quy luật quan sát                                           |
| :------------------------------------------------ | :-------------------: | :---------: | :---------: | :-------------------: | :------------------------------------------------------------ |
| **`obi_1`** / **`log_qty_ratio`** | **`+0.3129`** | `+0.1484` | `+0.1055` |      `+0.0706`      | Mạnh nhất ở khung `1s`, phân rã nhanh                  |
| **`obi_5`**                               |      `+0.3048`      | `+0.1447` | `+0.1016` |      `+0.0720`      | Suy giảm chậm hơn tầng 1                                  |
| **`obi_10`**                              |      `+0.2950`      | `+0.1413` | `+0.0997` | **`+0.0733`** | Bền nhất — vượt `obi_1` ở `30s`                     |
| **`ofi_sum_5`** *(0.5s)*                |      `+0.1838`      | `+0.0754` | `+0.0512` |      `+0.0376`      | Tích lũy 0.5s mạnh hơn `ofi_1` đơn tick (`+0.1540`) |
| **`ofi_sum_10`** *(1s)*                 |      `+0.1599`      | `+0.0628` | `+0.0412` |      `+0.0348`      | Loãng nhẹ so với cửa sổ 0.5s                             |
| **`past_ret_5_bps`** *(0.5s)*           |      `+0.0855`      | `+0.0249` | `+0.0143` |      `+0.0172`      | Yếu khi đứng riêng                                        |

**3 phát hiện vi cấu trúc nổi bật:**

* **Đa cộng tuyến giữa `obi_1` và `microprice_diff_bps`:** Do `spread_bps` đứng yên ở đúng 1 tick (`0.0023 bps`) trong phần lớn thời gian, $\text{microprice} - \text{mid\_price} = \frac{\text{spread}}{2} \cdot \text{OBI}_1$ khiến hai tín hiệu gần như đồng nhất tuyến tính.
* **Vật lý độ sâu sổ lệnh theo chân trời:** Trên mô hình Ridge chuẩn hóa, ở khung **`1s`** trọng số #1 thuộc về tầng 1 (`log_qty_ratio = +0.1755`), nhưng sang khung **`5s`** tầng 1 hết hạn rất nhanh nên **`obi_10` (`+0.1779`) vươn lên #1** còn `log_qty_ratio` tụt xuống #5 (`+0.0633`).
* **Hồi giá vi mô có điều kiện (*Conditional Mean-Reversion*):** Khi kết hợp cùng `obi_*` và `log_qty_ratio`, Ridge gán trọng số **âm mạnh** cho `past_ret_5_bps` (`-0.1213` ở `1s`, `-0.1338` ở `5s`) — ưu tiên tín hiệu sổ lệnh nén lực khi giá 0.5s vừa qua chưa kịp tăng trước, và chiết khấu khi giá đã chạy quá đà.

### 4.2. Hiệu năng Out-of-Sample: Lưới `100ms` (`~40,600` dòng Test)

|   Chân trời   | Mô hình                        |            Split            |                       IC                       |                     $R^2$                     |                     DirAcc                     | Nhận xét                                                     |
| :--------------: | :------------------------------- | :--------------------------: | :--------------------------------------------: | :---------------------------------------------: | :--------------------------------------------: | :------------------------------------------------------------- |
| **`1s`** | Single Feature (`obi_1`)       |             Test             |                   `0.3283`                   |                  `-0.0563`*                  |                   `67.62%`                   | Đúng chiều nhưng chưa quy đổi đơn vị bps             |
| **`1s`** | Ridge (`alpha=1000`)           | Train / Val / **Test** | `0.3112` / `0.3389` / **`0.3284`** | `0.0595` / `0.0516` / **`+0.0405`** | `65.49%` / `67.42%` / **`67.32%`** | Tổng quát hóa rất ổn định                               |
| **`1s`** | **LightGBM**               | Train / Val / **Test** | `0.3203` / `0.3352` / **`0.3327`** | `0.0611` / `0.0542` / **`+0.0518`** | `65.83%` / `67.46%` / **`67.77%`** | **#1 khung `1s` trên cả 3 chỉ số, không overfit** |
| **`5s`** | Single Feature (`obi_1`)       |             Test             |                   `0.1676`                   |                   `+0.0086`                   |                   `57.24%`                   | SNR giảm mạnh so với `1s`                                 |
| **`5s`** | **Ridge (`alpha=1000`)** | Train / Val / **Test** | `0.1427` / `0.1741` / **`0.1703`** | `0.0151` / `0.0150` / **`+0.0178`** | `55.53%` / `57.07%` / **`56.65%`** | **#1 khung `5s`, bền vững nhất khi nhiễu >98%**    |
| **`5s`** | LightGBM                         | Train / Val / **Test** | `0.1859` / `0.1754` / **`0.1513`** | `0.0216` / `0.0131` / **`+0.0026`** | `56.69%` / `56.54%` / **`53.08%`** | Overfit khi tỷ lệ tín hiệu/nhiễu thấp                    |

*\*`$R^2$` âm của `obi_1` đơn lẻ ở `1s` là hiệu ứng thang đo: `obi_1 ∈ [-1, 1]` chưa hiệu chỉnh về biên độ `bps` thực tế của `fwd_ret_1s_bps`.*
![alt text](figs/reality_check.png)

### 4.3. So sánh với Chuỗi thời gian cổ điển: Lưới `1s` không chồng lấn (`4,065` giây Test)

| Mô hình                                          |       Test IC       |     Test $R^2$     |     Test DirAcc     | Phân tích tham số & kết luận                                                                                                                                                                              |
| :------------------------------------------------- | :------------------: | :-------------------: | :------------------: | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`ARIMA(2, 0, 1)` (Chỉ lịch sử giá)** |      `0.0102`      |      `-0.0006`      | **`50.82%`** | **Mù sổ lệnh → tương đương tung đồng xu**                                                                                                                                                     |
| Single Feature (`obi_1`, 1s)                     |      `0.3368`      |      `-0.0403`      |      `68.83%`      | Sổ lệnh vượt trội tuyệt đối lịch sử giá                                                                                                                                                             |
| **`Ridge` (Sổ lệnh, 1s)**                | **`0.3404`** | **`+0.0541`** | **`68.36%`** | **Tốt nhất theo nguyên lý Occam's Razor**                                                                                                                                                            |
| `ARIMAX(2, 0, 1)` (Sổ lệnh + ARMA)             |      `0.3387`      |      `+0.0509`      |      `68.32%`      | `log_qty_ratio` (`p=0.0000`) & `obi_1` (`p=0.0149`) có ý nghĩa; `ar.L1/ar.L2/ma.L1` đều vô nghĩa (`p = 0.85–0.87`, triệt tiêu AR–MA); $\sigma = \sqrt{3.149} \approx 1.77\text{ bps}$ |

![alt text](figs/arma_family_check.png)

### 4.4. Reality Check — Lợi nhuận Out-of-Sample vs Spread & Phí giao dịch

Giả lập vào lệnh Market 2 chiều (Long Top $k\%$, Short Bottom $k\%$) theo tín hiệu `Ridge` trên tập Test:

|      Khung      | Nhóm tín hiệu         |    Số lệnh    |     Win Rate     |      Gross (bps)      |     After Spread     | After VIP Fee (`2 bps`) | After Spot Fee (`20 bps`) |
| :--------------: | :----------------------- | :-------------: | :--------------: | :-------------------: | :-------------------: | :-----------------------: | :-------------------------: |
| **`1s`** | `Top/Bot 50%`          |     40,646     |     39.41%*     |      `+0.2461`      |      `+0.2431`      |        `-1.7569`        |        `-19.7569`        |
| **`1s`** | `Top/Bot 25%`          |     20,324     |      48.44%      |      `+0.4052`      |      `+0.4019`      |        `-1.5981`        |        `-19.5981`        |
| **`1s`** | `Top/Bot 10%`          |      8,130      |      60.37%      |      `+0.5963`      |      `+0.5918`      |        `-1.4082`        |        `-19.4082`        |
| **`1s`** | **`Top/Bot 5%`** | **4,066** | **67.29%** | **`+0.6950`** | **`+0.6887`** |   **`-1.3113`**   |   **`-19.3113`**   |
| **`5s`** | `Top/Bot 10%`          |      8,118      |      63.25%      |      `+0.7910`      |      `+0.7863`      |        `-1.2137`        |        `-19.2137`        |
| **`5s`** | `Top/Bot 5%`           |      4,060      |      64.36%      |      `+0.8480`      |      `+0.8409`      |        `-1.1591`        |        `-19.1591`        |
| **`5s`** | **`Top/Bot 1%`** |  **812**  | **67.24%** | **`+1.1144`** | **`+1.0909`** |   **`-0.9091`**   |   **`-18.9091`**   |

**Ở `Top/Bot 50%` khung `1s`, nhiều tick BTC đứng yên (`gross_returns == 0.0`) nên `win_rate` (`> 0`) thấp hơn `DirAcc` (`!= 0`).*

---

## 5. Kết luận & Hướng phát triển tiếp theo

### Kết luận cốt lõi

1. **Hạ tầng thu thập đạt chuẩn sản xuất nhỏ:** Pipeline chạy ổn định ~99.99% độ phủ ở `100ms` với dung lượng chỉ ~`56 MB/ngày`, vượt qua toàn bộ 6 nhóm kiểm toán chất lượng và 104 unit test.
2. **Alpha vi cấu trúc là có thật:** Sổ lệnh L2 (`obi_*`, `log_qty_ratio`, `ofi_sum_5`) dự đoán hướng đi 1s–5s của BTCUSDT vượt trội hoàn toàn so với chỉ nhìn lịch sử giá (`ARIMA`: `50.8%` vs `Ridge/LightGBM`: `67.8–68.4%`), tạo lãi sau spread **`+0.69` đến `+1.09 bps/lệnh`** (gấp **300–500 lần `spread_bps`**).
3. **Bức tường phí giao dịch (The Fee Wall):** Vì biên độ giá 1s–5s quá nhỏ so với phí Taker Binance Spot VIP0 (`20 bps` khứ hồi) và cả phí VIP (`2 bps`), tín hiệu này **không sinh lời nếu vào lệnh Market (Taker)** — đúng bản chất thực tế của giao dịch tần suất cao.

### Hướng tiếp theo

* **Chuyển sang chiến lược Maker (Limit Order / Market Making):** Sử dụng tín hiệu `Ridge`/`LightGBM` để nghiêng giá đặt (*quote skewing*) và hủy lệnh tránh bị khớp hớ (*adverse selection*) trên các cặp 0-fee hoặc thị trường Futures có phí Maker thấp/rebate.
* **Tầng dữ liệu Bronze (Raw Diff + Snapshot + `aggTrade`):** Lưu song song dữ liệu thô nén (`.jsonl.gz`) để dựng **Replay Backtester** tái sử dụng trực tiếp `LocalOrderbook` và `MicrostructureExtractor` (đảm bảo Zero Train/Serve Skew) và ước lượng hàng chờ Limit Order.
* **Paper Trading Live & Walk-Forward đa ngày:** Cắm trực tiếp mô hình vào `main.py` để đo độ hao hụt Alpha do độ trễ mạng thực (`LAT ≈ 100–250 ms`), đồng thời thu dữ liệu nhiều ngày để kiểm định chống Regime Shift.
