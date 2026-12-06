# Mini-Orderbook — Real-Time L2 Orderbook Pipeline & Microstructure Alpha Lab

# Mini-Orderbook

Hệ thống end-to-end thu thập và tái dựng sổ lệnh L2 thời gian thực cho **Binance Spot (`BTCUSDT`)**, trích xuất đặc trưng vi cấu trúc thị trường (**OBI, OFI, Microprice, Spread**), lưu trữ bất đồng bộ theo phân vùng **Hive Parquet**, kiểm toán chất lượng dữ liệu bằng **Polars**, và kiểm định tín hiệu Alpha / Machine Learning **Out-of-Sample** (không Data Leakage).
Hệ thống **Real-Time L2 Orderbook & Microstructure Alpha Lab** kết nối trực tiếp **Binance Spot (`BTCUSDT`)**: tái dựng sổ lệnh chuẩn giao thức sequence-gap, trích xuất đặc trưng vi cấu trúc (**OBI, OFI, Microprice, Spread**), lưu trữ bất đồng bộ **Hive Parquet**, kiểm toán chất lượng dữ liệu bằng **Polars**, và kiểm định mô hình **Out-of-Sample** (Ridge, LightGBM, ARIMA/ARIMAX).

> Xem báo cáo chi tiết kiến trúc, kết quả kiểm toán dữ liệu (`203,500` tick live @ `100ms`) và kết quả thực nghiệm Alpha/ML tại **[report.md](./report.md)**.

---

## 1. Kiến trúc hệ thống

## Kiến trúc tổng quan

```text
Binance Spot (REST Snapshot + WebSocket Diff Stream)
        │
        ▼
OrderbookSyncManager (Producer → asyncio.Queue → Consumer + Auto-Resync)
        │
        ▼
LocalOrderbook (SortedDict, int-scaled × 10⁸, strict sequence bridging)
        │
        ▼
MicrostructureExtractor (OBI 1/5/10, Cont-Kukanov-Stoikov OFI, Microprice, Spread)
        │
        ▼
ParquetFeatureWriter (RAM batching + asyncio.to_thread + atomic .tmp → os.replace)
        │
        ▼
data/features/symbol=<SYMBOL>/date=YYYY-MM-DD/hour=HH/part_<start>_<end>.parquet
        │
        ├──▶ scripts/audit_features.py   (Polars Lazy Data Quality Audit)
        └──▶ research/alpha_lab.ipynb    (Alpha Decay, Ridge, LightGBM, ARIMA/ARIMAX, Cost Check)
Binance Spot (REST + WS)
  → OrderbookSyncManager (Queue + Auto-Resync)
  → LocalOrderbook (int-scaled × 10⁸)
  → MicrostructureExtractor (OBI / OFI / Microprice / Spread)
  → ParquetFeatureWriter (Hive UTC Parquet, atomic replace)
  → scripts/audit_features.py (Polars Audit) & research/alpha_lab.ipynb (Alpha / ML Lab)
```

### Các quyết định kỹ thuật cốt lõi

* **Độ chính xác nguyên (`int-scaled`):** Giá và khối lượng trong `LocalOrderbook` và bước so sánh của `OFI` được scale lên số nguyên (`× 10^8` qua `Decimal`) để loại bỏ hoàn toàn sai số dấu phẩy động (`0.1 + 0.2 != 0.3`), chỉ chuyển sang `float` ở lớp vỏ `FeatureRow`.
* **Đồng bộ sổ lệnh an toàn:** `OrderbookSyncManager` tách producer/consumer qua `asyncio.Queue`, kiểm tra chặt điều kiện cầu nối `U <= lastUpdateId + 1 <= u` và tính liên tục `U == prev_u + 1`; khi phát hiện gap hoặc crossed book sẽ tự động reconnect kèm backoff và gọi `on_reset` để xóa trạng thái `OFI` cũ (`is_resync=True`, `ofi_1=0.0`).
* **Lưu trữ nguyên tử & tối ưu ổ đĩa:** Gom lô trên RAM theo 2 ngưỡng (`batch_size=500` hoặc `flush_interval_sec=60s` đo bằng `time.monotonic()`), đẩy I/O sang thread nền, ghi file tạm ẩn rồi `os.replace` nguyên tử theo Hive Partitioning UTC+0 (~`70 bytes/dòng`).
* **Nghiên cứu chuẩn định lượng (0% Data Leakage):** Tạo nhãn tương lai bằng `join_asof(strategy="forward", by="session_id", tolerance=2_000)`, chia Train/Val/Test thuần theo thời gian kèm **Purge Gap**, chuẩn hóa chỉ `fit` trên tập Train, và kiểm định ARIMA/ARIMAX trên lưới 1 giây không chồng lấn.

---

## 2. Cấu trúc thư mục

## Cấu trúc thư mục

```text
Mini-Orderbook/
├── config/
│   └── settings.yaml                 # Cấu hình sàn, cặp giao dịch, tốc độ (100ms / 1000ms)
├── config/settings.yaml          # Cấu hình sàn, symbol, scale, depth_update_speed (100ms / 1000ms)
├── src/
│   ├── config.py                     # Nạp cấu hình YAML
│   ├── connector/
│   │   ├── base.py                   # Interface BaseExchangeConnector
│   │   ├── binance_spot.py           # REST snapshot & WebSocket diff stream (Decimal scaling)
│   │   ├── helper.py                 # Hàm tiện ích parse & chuẩn hóa dữ liệu sàn
│   │   └── sync.py                   # OrderbookSyncManager (Queue, bridging, reconnect, on_reset)
│   ├── orderbook/
│   │   ├── model.py                  # Snapshot, Diff, SyncStatus, DiffApplyResult
│   │   └── Orderbook.py              # LocalOrderbook state machine
│   ├── features/
│   │   ├── model.py                  # FeatureRow (15 trường, frozen dataclass + slots)
│   │   └── extractor.py              # MicrostructureExtractor (OBI, OFI, Microprice, Spread)
│   └── storage/
│       └── parquet_writer.py         # ParquetFeatureWriter (Hive UTC + atomic replace)
├── scripts/
│   └── audit_features.py             # CLI kiểm toán chất lượng dữ liệu 6 nhóm (Polars Lazy)
├── research/
│   └── alpha_lab.ipynb               # Notebook nghiên cứu Alpha, ML Baseline & Reality Check
├── tests/                            # 104 unit tests (pytest)
│   ├── test_binance_spot.py
│   ├── test_local_orderbook.py
│   ├── test_features.py
│   ├── test_parquet_writer.py
│   └── test_audit_features.py
├── main.py                           # Điểm chạy pipeline thu thập live
│   ├── config.py                 # Nạp cấu hình YAML
│   ├── connector/                # Binance Spot REST/WS connector & OrderbookSyncManager
│   ├── orderbook/                # LocalOrderbook state machine & data models
│   ├── features/                 # FeatureRow (15 trường) & MicrostructureExtractor
│   └── storage/                  # ParquetFeatureWriter (batching + atomic flush)
├── scripts/audit_features.py     # CLI kiểm toán chất lượng dữ liệu 6 nhóm (Polars Lazy)
├── research/alpha_lab.ipynb      # Notebook nghiên cứu Alpha Decay, ML Baseline & Cost Check
├── tests/                        # 104 unit tests (pytest)
├── main.py                       # Chạy pipeline thu thập dữ liệu live
├── report.md                     # Báo cáo kỹ thuật & kết quả thực nghiệm chi tiết
└── requirements.txt
```

---

## 3. Cài đặt & Cách chạy

## Cài đặt & Cách chạy

### Bước 1: Tạo môi trường & cài thư viện

### 1. Yêu cầu & Cài đặt

* Python `3.11+` (đã kiểm thử trên Python `3.14` trong `venv`).

```powershell
# Clone dự án và vào thư mục gốc
git clone https://github.com/Quanbro07/Mini-Orderbook
cd Mini-Orderbook

# Tạo môi trường ảo và cài thư viện
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Bước 2: Cấu hình (`config/settings.yaml`)

Chỉnh cặp giao dịch và tốc độ cập nhật sổ lệnh (`100ms` cho nghiên cứu vi cấu trúc độ phân giải cao, hoặc `1000ms`

### 2. Cấu hình (`config/settings.yaml`)

```yaml
exchange: binance_spot
symbol: BTCUSDT
scale: 100000000
depth_update_speed: 100ms
depth_update_speed: 100ms   # 100ms (khuyến nghị) hoặc 1000ms
```

### Bước 3: Chạy các thành phần chính

* **Thu thập dữ liệu live (dừng sạch bằng `Ctrl+C` để xả nốt lô dư trên RAM):**

### 3. Các lệnh chạy chính

* **Thu thập dữ liệu live** *(nhấn `Ctrl+C` để dừng sạch và xả nốt lô dư trên RAM xuống đĩa)*:

  ```powershell
  python main.py
  ```
* **Kiểm toán chất lượng dữ liệu (Data Quality Audit):**

  ```powershell
  python scripts/audit_features.py
  # Tùy chọn chỉ định cặp hoặc thư mục cụ thể:
  # Hoặc chỉ định cặp / thư mục cụ thể:
  python scripts/audit_features.py --symbol BTCUSDT
  python scripts/audit_features.py --path data/features/symbol=BTCUSDT/date=2026-12-06
  ```

  *(Script trả về exit code `1` nếu có bất kỳ lỗi `FAIL` nào.)*
* **Chạy toàn bộ bộ kiểm thử tự động:**
* **Chạy bộ Unit Test (`104 passed`):**

  ```powershell
  pytest -v
  ```
* **Chạy phòng thí nghiệm Alpha Research:**
* **Chạy Alpha Research Lab:**
  Mở `research/alpha_lab.ipynb`, chọn kernel `venv`, rồi chạy **Run All**.

---

## 4. Báo cáo kết quả thực nghiệm (Executive Report)

### 4.1. Kiểm thử phần mềm

Toàn bộ 5 module kiểm thử (`test_binance_spot`, `test_local_orderbook`, `test_features`, `test_parquet_writer`, `test_audit_features`) đều xanh: **`104 passed`** (~`0.8s`).

### 4.2. Kiểm toán chất lượng dữ liệu Live (`BTCUSDT @ 100ms`)

Dữ liệu thu liên tục ~5 giờ 39 phút (`2026-12-06 00:52:06 → 06:31:18 UTC`) qua `scripts/audit_features.py`:

| Hạng mục Audit                 | Kết quả đo được                                                                                                                                 | Trạng thái |
| :------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------- | :----------: |
| **Quy mô & Lưu trữ**    | `203,500` dòng / `407` file Parquet (~`14 MB`, ~`2.3 MB/giờ`, `0` file `.tmp`)                                                          |   `PASS`   |
| **Toàn vẹn giá trị**   | `0` null, `0` NaN, `0` Inf                                                                                                                      |   `PASS`   |
| **Thứ tự & Trùng lặp** | `0` trùng `last_update_id`, `0` lùi `event_time_ms`, `0` ID không tăng                                                                  |   `PASS`   |
| **Liên tục & Resync**    | `dt_median = 100 ms`, `dt_p99 = 101 ms`, `dt_max = 201 ms`, **`0` gap > 1s**, `1` resync khởi động (`0` vi phạm `ofi_1 != 0`) |   `PASS`   |
| **Bất biến sổ lệnh**   | `0` crossed/locked book, `0` giá/khối lượng ≤ 0, `0` OBI ngoài `[-1, 1]`, `0` microprice ngoài `[bid, ask]`                        |   `PASS`   |
| **Độ phủ theo giờ**    | `35,991 – 36,000` dòng/giờ (đạt **~99.99%** ngưỡng lý thuyết `36,000` dòng/giờ ở `100ms`)                                     |   `PASS`   |
| **Độ trễ (`LAT`)**    | `min = 86 ms`, `p50 = 245 ms`, `p95 = 313 ms`, `0` dòng âm                                                                                  |   `PASS`   |

> **Verdict tổng thể:** **`PASS`** — tập dữ liệu sạch, không đứt đoạn, đủ tiêu chuẩn nghiên cứu định lượng.

### 4.3. Phân tích tín hiệu đơn lẻ & Alpha Decay (`203,500` tick)

Tương quan thứ hạng **Spearman IC** giữa các đặc trưng vi cấu trúc và lợi nhuận tương lai `mid_price` (`fwd_ret_Hs_bps`):

| Đặc trưng (Feature)                            |        `1s`        |   `5s`   |   `10s`   |        `30s`        | Nhận xét                                                  |
| :------------------------------------------------ | :-------------------: | :---------: | :---------: | :-------------------: | :---------------------------------------------------------- |
| **`obi_1`** / **`log_qty_ratio`** | **`+0.3129`** | `+0.1484` | `+0.1055` |      `+0.0706`      | Mạnh nhất ở khung `1s`                                 |
| **`obi_5`**                               |      `+0.3048`      | `+0.1447` | `+0.1016` |      `+0.0720`      | Suy giảm chậm hơn `obi_1`                              |
| **`obi_10`**                              |      `+0.2950`      | `+0.1413` | `+0.0997` | **`+0.0733`** | Vượt `obi_1` ở chân trời dài (`30s`)              |
| **`ofi_sum_5`** *(0.5s)*                |      `+0.1838`      | `+0.0754` | `+0.0512` |      `+0.0376`      | Mạnh hơn `ofi_1` đơn tick (`+0.1540`)               |
| **`past_ret_5_bps`** *(0.5s)*           |      `+0.0855`      | `+0.0249` | `+0.0143` |      `+0.0172`      | Đứng riêng yếu; đảo dấu âm trong hồi quy đa biến |

**Phát hiện vi cấu trúc chính:**

1. **Alpha Decay nhanh:** Tín hiệu sổ lệnh mạnh nhất ở `1s`, giảm một nửa sau `5s`, còn ~1/4 ở `30s`.
2. **Vật lý độ sâu sổ lệnh:** Trọng số chuẩn hóa của Ridge cho thấy ở khung `1s`, mô hình tin nhất vào tầng 1 (`log_qty_ratio = +0.1755`); nhưng sang khung `5s`, tầng 1 bị "thiu" nhanh nên **`obi_10` (`+0.1779`) nhảy lên vị trí #1**.
3. **Hồi giá vi mô có điều kiện (*Conditional Mean-Reversion*):** Khi giữ cố định `obi_*` và `log_qty_ratio`, Ridge luôn gán hệ số **âm mạnh** cho `past_ret_5_bps` (`-0.1213` ở `1s`, `-0.1338` ở `5s`) — ưu tiên tín hiệu sổ lệnh mạnh khi giá 0.5s vừa qua *chưa kịp chạy trước*.

### 4.4. So sánh mô hình Out-of-Sample (60% Train / 20% Val / 20% Test + Purge Gap)

#### A. Trên toàn bộ lưới `100ms` (~`40,600` dòng Test)

|   Chân trời   | Mô hình                        |       Test IC       |     Test $R^2$     |     Test DirAcc     | Nhận xét                                                                                 |
| :--------------: | :------------------------------- | :------------------: | :-------------------: | :------------------: | :----------------------------------------------------------------------------------------- |
| **`1s`** | Single Feature (`obi_1`)       |      `0.3283`      |     `-0.0563`*     |      `67.62%`      | Đúng chiều nhưng chưa scale sang bps                                                  |
| **`1s`** | Ridge (`alpha=1000`)           |      `0.3284`      |      `+0.0405`      |      `67.32%`      | Ổn định, chống đa cộng tuyến tốt                                                   |
| **`1s`** | **LightGBM**               | **`0.3327`** | **`+0.0518`** | **`67.77%`** | **Tốt nhất ở `1s`, không overfit (`Train/Val/Test IC = 0.320/0.335/0.333`)** |
| **`5s`** | Single Feature (`obi_1`)       |      `0.1676`      |      `+0.0086`      |      `57.24%`      | SNR giảm mạnh ở khung 5s                                                                |
| **`5s`** | **Ridge (`alpha=1000`)** | **`0.1703`** | **`+0.0178`** | **`56.65%`** | **Bền vững nhất khi nhiễu tăng (`Train/Val/Test R² = 0.015/0.015/0.018`)**   |
| **`5s`** | LightGBM                         |      `0.1513`      |      `+0.0026`      |      `53.08%`      | Overfit khi nhiễu chiếm >98% phương sai                                                |

*\*`$R^2$` của `obi_1` đơn lẻ bị âm ở `1s` vì giá trị nằm trong `[-1, 1]` chưa hiệu chỉnh về biên độ `bps` của `fwd_ret_1s_bps`.*

#### B. So sánh với mô hình chuỗi thời gian cổ điển trên lưới `1s` không chồng lấn (`4,065` giây Test, 0% Leakage)

| Mô hình                                          |       Test IC       |     Test $R^2$     |     Test DirAcc     | Kết luận                                                          |
| :------------------------------------------------- | :------------------: | :-------------------: | :------------------: | :------------------------------------------------------------------ |
| **`ARIMA(2, 0, 1)` (Chỉ lịch sử giá)** |      `0.0102`      |      `-0.0006`      | **`50.82%`** | **Tương đương tung đồng xu**                           |
| Single Feature (`obi_1`)                         |      `0.3368`      |      `-0.0403`      |      `68.83%`      | Sổ lệnh vượt trội hoàn toàn lịch sử giá                   |
| **`Ridge` (Sổ lệnh)**                    | **`0.3404`** | **`+0.0541`** | **`68.36%`** | **Hiệu quả nhất (Occam's Razor)**                          |
| `ARIMAX(2, 0, 1)` (Sổ lệnh + ARMA)             |      `0.3387`      |      `+0.0509`      |      `68.32%`      | Các tham số `ar.L1/ar.L2/ma.L1` đều vô nghĩa (`p > 0.85`) |

### 4.5. Reality Check — Lợi nhuận Out-of-Sample vs Chi phí giao dịch

Giả lập vào lệnh 2 chiều (Long Top $k\%$, Short Bottom $k\%$) theo dự đoán `Ridge` trên tập Test:

|   Chân trời   | Ngưỡng lọc   | Số lệnh |     Win Rate     |     Gross (bps)     |     After Spread     | After VIP Fee (`2 bps`) | After Spot Fee (`20 bps`) |
| :--------------: | :-------------- | :-------: | :--------------: | :------------------: | :------------------: | :-----------------------: | :-------------------------: |
| **`1s`** | `Top/Bot 50%` |  40,646  |      39.41%      |      `+0.246`      |      `+0.243`      |        `-1.757`        |         `-19.757`         |
| **`1s`** | `Top/Bot 5%`  |   4,066   | **67.29%** | **`+0.695`** | **`+0.689`** |        `-1.311`        |         `-19.311`         |
| **`5s`** | `Top/Bot 5%`  |   4,060   |      64.36%      |      `+0.848`      |      `+0.841`      |        `-1.159`        |         `-19.159`         |
| **`5s`** | `Top/Bot 1%`  |    812    | **67.24%** | **`+1.114`** | **`+1.091`** |        `-0.909`        |         `-18.909`         |

**Kết luận thực chiến:**

* Tín hiệu Alpha từ sổ lệnh L2 **là có thật và tăng đơn điệu theo độ tự tin mô hình**, tạo lợi nhuận sau spread (`+0.69` đến `+1.09 bps/lệnh`) cao gấp **300–500 lần `spread_bps`** (`0.0023 bps`) của BTCUSDT.
* Tuy nhiên, biên độ biến động 1s–5s nhỏ hơn rất nhiều so với **Bức tường phí Taker (`20 bps` khứ hồi trên Binance Spot VIP0)** $\rightarrow$ tín hiệu này **không thể khai thác bằng lệnh Market (Taker) trên Spot thường**.

---

## 5. Hướng mở rộng tiềm năng (Future Work)

1. **Chiến lược Maker (Limit Order / Market Making):** Chuyển sang đặt lệnh Limit ở `best_bid`/`best_ask` trên cặp 0-fee hoặc tài khoản Maker/Futures, dùng tín hiệu `Ridge`/`LightGBM` để nghiêng giá đặt (*quote skewing*) và tránh bị khớp hớ (*adverse selection*).
2. **Tầng lưu trữ Bronze (Raw Diff/Snapshot) + `aggTrade`:** Ghi song song raw stream nén (`.jsonl.gz`) và luồng khớp lệnh thực tế để dựng **Event-driven Replay Backtester** tái sử dụng chính `LocalOrderbook` và `MicrostructureExtractor` (Zero Train/Serve Skew).
3. **Paper Trading Live & Kiểm định đa ngày:** Nối mô hình vào `main.py` chạy mô phỏng thời gian thực để đo tác động thực tế của độ trễ mạng (`LAT ≈ 100–250 ms`), và mở rộng thu thập nhiều ngày kết hợp **Walk-Forward Validation**.

## Điểm nhấn kết quả (tóm tắt)

* **Ổn định hệ thống:** Thu liên tục `203,500` dòng live (`BTCUSDT @ 100ms`, ~`5h39m`, `14 MB`), đạt **~99.99% độ phủ**, `0` gap > 1s, `0` crossed book, **`OVERALL VERDICT: PASS`**.
* **Sức mạnh tín hiệu:** Sổ lệnh L2 đạt **Test IC = `0.33–0.34`** và **DirAcc = `67.8–68.8%`** ở khung `1s` (vượt xa `ARIMA` chỉ nhìn giá với `50.8%`).
* **Thực tế chi phí:** Lãi sau spread đạt **`+0.69` đến `+1.09 bps/lệnh`** (gấp >300 lần spread), nhưng chưa vượt phí Taker Spot VIP0 (`20 bps`) → chi tiết phân tích tại **[report.md](./report.md)**.
