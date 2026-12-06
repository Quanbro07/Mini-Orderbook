from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from scripts.audit_features import (
    AuditStatus,
    check_domain_invariants,
    check_gaps_and_resync,
    check_hourly_coverage,
    check_integrity,
    check_latency,
    check_monotonicity,
    load_features,
    print_report,
)
from src.features.model import FeatureRow


def _make_row(
    event_time_ms: int,
    update_id: int,
    *,
    latency_ms: int = 25,
    is_resync: bool = False,
    best_bid: float = 50000.00,
    best_ask: float = 50000.01,
    bid_qty_1: float = 1.5,
    ask_qty_1: float = 0.5,
    mid_price: float | None = None,
    microprice: float | None = None,
    spread_bps: float | None = None,
    obi_1: float = 0.5,
    obi_5: float = 0.3,
    obi_10: float = 0.2,
    ofi_1: float | None = None,
) -> dict:
    if mid_price is None:
        mid_price = (best_bid + best_ask) / 2.0
    if microprice is None:
        microprice = (best_bid * ask_qty_1 + best_ask * bid_qty_1) / (bid_qty_1 + ask_qty_1)
    if spread_bps is None:
        spread_bps = ((best_ask - best_bid) / mid_price) * 10_000.0
    if ofi_1 is None:
        ofi_1 = 0.0 if is_resync else 1.25

    row = FeatureRow(
        event_time_ms=event_time_ms,
        local_time_ms=event_time_ms + latency_ms,
        last_update_id=update_id,
        is_resync=is_resync,
        best_bid=best_bid,
        best_ask=best_ask,
        bid_qty_1=bid_qty_1,
        ask_qty_1=ask_qty_1,
        mid_price=mid_price,
        microprice=microprice,
        spread_bps=spread_bps,
        obi_1=obi_1,
        obi_5=obi_5,
        obi_10=obi_10,
        ofi_1=ofi_1,
    )
    return asdict(row)


def _write_partitioned_parquet(base_dir: Path, rows: list[dict], *, filename: str | None = None) -> Path:
    first_ts = rows[0]["event_time_ms"]
    last_ts = rows[-1]["event_time_ms"]
    dt = datetime.fromtimestamp(first_ts / 1000.0, tz=timezone.utc)
    part_dir = base_dir / f"date={dt:%Y-%m-%d}" / f"hour={dt:%H}"
    part_dir.mkdir(parents=True, exist_ok=True)
    out_path = part_dir / (filename or f"part_{first_ts}_{last_ts}.parquet")
    pl.DataFrame(rows).write_parquet(out_path)
    return out_path


def test_load_features_errors_when_missing_or_empty(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        load_features(tmp_path / "does_not_exist")

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError):
        load_features(empty_dir)


def test_clean_dataset_passes_all_checks(tmp_path: Path) -> None:
    base_dir = tmp_path / "symbol=BTCUSDT"
    h08 = int(datetime(2026, 12, 5, 8, 59, 59, 800000, tzinfo=timezone.utc).timestamp() * 1000)
    h09 = int(datetime(2026, 12, 5, 9, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    rows_h08 = [
        _make_row(h08, 100, is_resync=True),
        _make_row(h08 + 100, 101),
    ]
    rows_h09 = [
        _make_row(h09, 102),
        _make_row(h09 + 100, 103),
        _make_row(h09 + 200, 104),
    ]
    _write_partitioned_parquet(base_dir, rows_h08)
    _write_partitioned_parquet(base_dir, rows_h09)

    lf = load_features(base_dir)
    results = [
        check_integrity(lf, base_dir),
        check_monotonicity(lf),
        check_gaps_and_resync(lf),
        check_domain_invariants(lf),
        check_latency(lf),
    ]

    for res in results:
        assert res.status == AuditStatus.PASS, f"{res.name} failed unexpectedly: {res.issues}"
        assert res.issues == []

    assert results[0].metrics["total_rows"] == 5
    assert results[0].metrics["parquet_file_count"] == 2
    assert results[2].metrics["dt_median_ms"] == 100.0
    assert results[2].metrics["resync_count"] == 1

    hourly_df = check_hourly_coverage(lf)
    assert hourly_df.height == 2
    assert hourly_df["utc_hour"].to_list() == [8, 9]
    assert hourly_df["rows"].to_list() == [2, 3]
    assert hourly_df["resyncs"].to_list() == [1, 0]
    assert hourly_df["max_gap_ms"].to_list() == [100, 100]

    assert print_report(results, hourly_df) == AuditStatus.PASS


def test_check_integrity_detects_tmp_warn_and_null_nan_inf_fail(tmp_path: Path) -> None:
    base_dir = tmp_path / "symbol=BTCUSDT"
    ts = int(datetime(2026, 12, 5, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    part_path = _write_partitioned_parquet(
        base_dir,
        [
            _make_row(ts, 1, is_resync=True),
            _make_row(ts + 100, 2),
        ],
    )
    # Leftover .tmp on clean data -> WARN
    tmp_file = part_path.parent / ".part_leftover.parquet.tmp"
    tmp_file.write_bytes(b"partial")

    lf = load_features(base_dir)
    res_warn = check_integrity(lf, base_dir)
    assert res_warn.status == AuditStatus.WARN
    assert res_warn.metrics["tmp_file_count"] == 1

    # Corrupt data with null, NaN, and Inf alongside .tmp -> must stay FAIL (not downgraded to WARN)
    bad_rows = [
        _make_row(ts + 200, 3, obi_1=float("nan")),
        _make_row(ts + 300, 4, ofi_1=float("inf")),
    ]
    bad_rows[0]["obi_5"] = None
    _write_partitioned_parquet(base_dir, bad_rows)

    lf_bad = load_features(base_dir)
    res_fail = check_integrity(lf_bad, base_dir)
    assert res_fail.status == AuditStatus.FAIL
    assert res_fail.metrics["null_count"] == 1
    assert res_fail.metrics["nan_count"] == 1
    assert res_fail.metrics["inf_count"] == 1
    assert res_fail.metrics["tmp_file_count"] == 1


def test_check_monotonicity_detects_duplicates_and_out_of_order(tmp_path: Path) -> None:
    base_dir = tmp_path / "symbol=BTCUSDT"
    ts = int(datetime(2026, 12, 5, 11, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    rows = [
        _make_row(ts, 10, is_resync=True),
        _make_row(ts + 200, 12),
        _make_row(ts + 100, 12),  # time goes backwards AND duplicate/non-increasing ID
    ]
    _write_partitioned_parquet(base_dir, rows)

    res = check_monotonicity(load_features(base_dir))
    assert res.status == AuditStatus.FAIL
    assert res.metrics["duplicate_id_count"] == 1
    assert res.metrics["time_decreasing_count"] == 1
    assert res.metrics["id_non_increasing_count"] == 1


def test_check_gaps_and_resync_detects_large_gap_and_ofi_violation(tmp_path: Path) -> None:
    base_dir = tmp_path / "symbol=BTCUSDT"
    ts = int(datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    # Large gap (> 60s) with valid resync (ofi_1 == 0.0) -> WARN
    rows_gap = [
        _make_row(ts, 1, is_resync=True, ofi_1=0.0),
        _make_row(ts + 100, 2),
        _make_row(ts + 75_100, 3, is_resync=True, ofi_1=0.0),
    ]
    _write_partitioned_parquet(base_dir, rows_gap)

    res_warn = check_gaps_and_resync(load_features(base_dir))
    assert res_warn.status == AuditStatus.WARN
    assert res_warn.metrics["gap_over_60s"] == 1
    assert res_warn.metrics["resync_ofi_violation_count"] == 0
    assert len(res_warn.metrics["top_gaps_over_5s"]) == 1

    # Resync row with non-zero ofi_1 -> FAIL (must not be downgraded by WARN)
    rows_bad = [_make_row(ts + 75_200, 4, is_resync=True, ofi_1=3.5)]
    _write_partitioned_parquet(base_dir, rows_bad)

    res_fail = check_gaps_and_resync(load_features(base_dir))
    assert res_fail.status == AuditStatus.FAIL
    assert res_fail.metrics["resync_ofi_violation_count"] == 1


def test_check_domain_invariants_detects_violations_and_allows_float_eps(tmp_path: Path) -> None:
    base_dir = tmp_path / "symbol=BTCUSDT"
    ts = int(datetime(2026, 12, 5, 13, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    # Floating-point rounding jitter within 1e-9 on microprice should PASS
    eps_dir = base_dir / "eps_ok"
    _write_partitioned_parquet(
        eps_dir,
        [_make_row(ts, 1, is_resync=True, best_bid=100.0, best_ask=100.01, microprice=100.01 + 1e-12)],
    )
    assert check_domain_invariants(load_features(eps_dir)).status == AuditStatus.PASS

    # Four distinct microstructure violations -> FAIL (locked book isolates crossed/locked from microprice bounds)
    bad_dir = base_dir / "bad"
    rows = [
        _make_row(ts, 1, is_resync=True, bid_qty_1=0.0, microprice=50000.00),  # non-positive qty
        _make_row(ts + 100, 2, best_bid=50000.01, best_ask=50000.01, microprice=50000.01),  # locked book
        _make_row(ts + 200, 3, obi_5=1.25),  # OBI > 1.0
        _make_row(ts + 300, 4, best_bid=50000.00, best_ask=50000.01, microprice=50000.50),  # microprice out of bounds
    ]
    _write_partitioned_parquet(bad_dir, rows)

    res = check_domain_invariants(load_features(bad_dir))
    assert res.status == AuditStatus.FAIL
    assert res.metrics["non_positive_price_or_qty_count"] == 1
    assert res.metrics["crossed_or_locked_book_count"] == 1
    assert res.metrics["obi_out_of_bounds_count"] == 1
    assert res.metrics["microprice_out_of_bounds_count"] == 1

    # Crossed book (best_bid > best_ask) -> FAIL
    crossed_dir = base_dir / "crossed"
    _write_partitioned_parquet(
        crossed_dir,
        [_make_row(ts, 1, is_resync=True, best_bid=50000.05, best_ask=50000.01, microprice=50000.03)],
    )
    res_crossed = check_domain_invariants(load_features(crossed_dir))
    assert res_crossed.status == AuditStatus.FAIL
    assert res_crossed.metrics["crossed_or_locked_book_count"] == 1


def test_check_latency_detects_negative_and_high_latency(tmp_path: Path) -> None:
    ts = int(datetime(2026, 12, 5, 14, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    neg_dir = tmp_path / "neg"
    _write_partitioned_parquet(
        neg_dir,
        [
            _make_row(ts, 1, is_resync=True, latency_ms=-915),
            _make_row(ts + 100, 2, latency_ms=-912),
        ],
    )
    res_neg = check_latency(load_features(neg_dir))
    assert res_neg.status == AuditStatus.WARN
    assert res_neg.metrics["negative_lat_count"] == 2

    high_dir = tmp_path / "high"
    _write_partitioned_parquet(
        high_dir,
        [
            _make_row(ts, 1, is_resync=True, latency_ms=800),
            _make_row(ts + 100, 2, latency_ms=1200),
        ],
    )
    res_high = check_latency(load_features(high_dir))
    assert res_high.status == AuditStatus.WARN
    assert res_high.metrics["over_1s_lat_count"] == 1
