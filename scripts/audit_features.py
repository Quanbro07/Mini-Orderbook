import argparse
import sys
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

import polars as pl


class AuditStatus(Enum):
    PASS = 0
    WARN = 1
    FAIL = 2


@dataclass
class AuditResult:
    name: str
    status: AuditStatus
    metrics: dict[str, Any] = field(default_factory=dict)
    issues: list[str] = field(default_factory=list)


def load_features(base_dir: Path) -> pl.LazyFrame:
    """Scan all Parquet feature files under base_dir in deterministic path order."""
    if not base_dir.exists() or not base_dir.is_dir():
        raise FileNotFoundError(f"Directory not found: {base_dir}")

    parquet_files = sorted(base_dir.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No .parquet files found under: {base_dir}")

    return pl.scan_parquet(parquet_files, hive_partitioning=True)


def check_integrity(lf: pl.LazyFrame, base_dir: Path) -> AuditResult:
    """Group 1: File/row integrity, UTC coverage span, and null/NaN/Inf checks."""
    parquet_file_count = sum(1 for _ in base_dir.rglob("*.parquet"))
    tmp_file_count = sum(1 for _ in base_dir.rglob("*.tmp"))

    res = lf.select(
        pl.len().alias("total_rows"),
        pl.from_epoch(pl.col("event_time_ms").min(), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("start_utc"),
        pl.from_epoch(pl.col("event_time_ms").max(), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("end_utc"),
        pl.sum_horizontal(pl.all().is_null().sum()).alias("null_count"),
        pl.sum_horizontal(pl.col(pl.Float64).is_nan().sum()).alias("nan_count"),
        pl.sum_horizontal(pl.col(pl.Float64).is_infinite().sum()).alias("inf_count"),
    )

    df = res.collect()
    stats = df.row(0, named=True)
    stats["parquet_file_count"] = parquet_file_count
    stats["tmp_file_count"] = tmp_file_count

    status = AuditStatus.PASS
    issues: list[str] = []

    if stats["total_rows"] == 0:
        status = AuditStatus.FAIL
        issues.append("FAIL: Dataset has 0 rows")

    if stats["null_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(f"FAIL: Found {stats['null_count']} null values")

    if stats["nan_count"] > 0 or stats["inf_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['nan_count']} NaN and {stats['inf_count']} Inf values"
        )

    if tmp_file_count > 0:
        if status != AuditStatus.FAIL:
            status = AuditStatus.WARN
        issues.append(f"WARN: Found {tmp_file_count} leftover .tmp file(s)")

    return AuditResult(
        name="INTEGRITY",
        status=status,
        metrics=stats,
        issues=issues,
    )
        
         
    


def check_monotonicity(lf: pl.LazyFrame) -> AuditResult:
    """Group 2: Strict ordering and duplicate detection in raw file order."""
    
    res = lf.select(
        pl.len().alias("total_rows"),
        (pl.len() - pl.col("last_update_id").n_unique()).alias("duplicate_id_count"),
        (pl.col("event_time_ms").diff() < 0).sum().alias("time_decreasing_count"),
        (pl.col("last_update_id").diff() <= 0).sum().alias("id_non_increasing_count"),
    )

    df = res.collect()
    stats = df.row(0, named=True)

    status = AuditStatus.PASS
    issues: list[str] = []

    if stats["duplicate_id_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(f"FAIL: Found {stats['duplicate_id_count']} duplicate last_update_id")

    if stats["time_decreasing_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(f"FAIL: Found {stats['time_decreasing_count']} decreasing event_time_ms")

    if stats["id_non_increasing_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['id_non_increasing_count']} non-increasing last_update_id"
        )

    return AuditResult(
        name="MONOTONICITY",
        status=status,
        metrics=stats,
        issues=issues,
    )
        

def check_gaps_and_resync(lf: pl.LazyFrame) -> AuditResult:
    """Group 3: Event-time gaps, resync frequency, and resync-OFI invariant."""
    sorted_lf = lf.sort(["event_time_ms", "last_update_id"]).with_columns(
        pl.col("event_time_ms").diff().alias("dt_ms"),
        pl.col("event_time_ms").shift(1).alias("prev_event_time_ms"),
    )

    metrics = sorted_lf.select(
        pl.len().alias("total_rows"),
        pl.col("dt_ms").median().alias("dt_median_ms"),
        pl.col("dt_ms").quantile(0.95).alias("dt_p95_ms"),
        pl.col("dt_ms").quantile(0.99).alias("dt_p99_ms"),
        pl.col("dt_ms").max().alias("dt_max_ms"),
        (pl.col("dt_ms") > 1_000).sum().alias("gap_over_1s"),
        (pl.col("dt_ms") > 5_000).sum().alias("gap_over_5s"),
        (pl.col("dt_ms") > 60_000).sum().alias("gap_over_60s"),
        pl.col("is_resync").sum().alias("resync_count"),
        (pl.col("is_resync") & (pl.col("ofi_1") != 0.0))
        .sum()
        .alias("resync_ofi_violation_count"),
    ).collect()

    stats = metrics.row(0, named=True)

    status = AuditStatus.PASS
    issues: list[str] = []
    resync_threshold = 0.01  # 1%
    unexpected_resyncs = max(0, stats["resync_count"] - 1)

    if stats["resync_ofi_violation_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['resync_ofi_violation_count']} resync row(s) with ofi_1 != 0.0"
        )

    if stats["gap_over_60s"] > 0:
        if status != AuditStatus.FAIL:
            status = AuditStatus.WARN
        issues.append(f"WARN: Found {stats['gap_over_60s']} gap(s) > 60s")

    if stats["gap_over_5s"] > 0:
        top_gaps_df = (
            sorted_lf.filter(pl.col("dt_ms") > 5_000)
            .select(
                pl.from_epoch("prev_event_time_ms", time_unit="ms")
                .dt.replace_time_zone("UTC")
                .alias("gap_start_utc"),
                pl.from_epoch("event_time_ms", time_unit="ms")
                .dt.replace_time_zone("UTC")
                .alias("gap_end_utc"),
                pl.col("dt_ms"),
            )
            .top_k(5, by="dt_ms")
            .collect()
        )
        stats["top_gaps_over_5s"] = [
            f"{row['gap_start_utc']} -> {row['gap_end_utc']} ({row['dt_ms']} ms)"
            for row in top_gaps_df.iter_rows(named=True)
        ]

    if (
        stats["total_rows"] > 0
        and unexpected_resyncs > resync_threshold * stats["total_rows"]
    ):
        if status != AuditStatus.FAIL:
            status = AuditStatus.WARN
        issues.append(
            f"WARN: High unexpected resync count ({unexpected_resyncs}/{stats['total_rows']} rows)"
        )

    return AuditResult(
        name="GAPS_AND_RESYNC",
        status=status,
        metrics=stats,
        issues=issues,
    )


def check_domain_invariants(lf: pl.LazyFrame) -> AuditResult:
    """Group 4: Orderbook microstructure invariants and feature distribution quantiles."""
    eps = 1e-9
    df = lf.select(
        (
            (pl.col("best_bid") <= 0)
            | (pl.col("best_ask") <= 0)
            | (pl.col("bid_qty_1") <= 0)
            | (pl.col("ask_qty_1") <= 0)
        )
        .sum()
        .alias("non_positive_price_or_qty_count"),
        ((pl.col("best_ask") <= pl.col("best_bid")) | (pl.col("spread_bps") <= 0))
        .sum()
        .alias("crossed_or_locked_book_count"),
        (
            (~pl.col("obi_1").is_between(-1.0, 1.0))
            | (~pl.col("obi_5").is_between(-1.0, 1.0))
            | (~pl.col("obi_10").is_between(-1.0, 1.0))
        )
        .sum()
        .alias("obi_out_of_bounds_count"),
        (
            (pl.col("microprice") < pl.col("best_bid") - eps)
            | (pl.col("microprice") > pl.col("best_ask") + eps)
        )
        .sum()
        .alias("microprice_out_of_bounds_count"),
        pl.col("spread_bps").quantile(0.01).alias("spread_bps_p01"),
        pl.col("spread_bps").median().alias("spread_bps_p50"),
        pl.col("spread_bps").quantile(0.99).alias("spread_bps_p99"),
        pl.col("spread_bps").max().alias("spread_bps_max"),
        pl.col("ofi_1").quantile(0.01).alias("ofi_1_p01"),
        pl.col("ofi_1").median().alias("ofi_1_p50"),
        pl.col("ofi_1").quantile(0.99).alias("ofi_1_p99"),
        pl.col("ofi_1").max().alias("ofi_1_max"),
    ).collect()

    stats = df.row(0, named=True)

    status = AuditStatus.PASS
    issues: list[str] = []

    if stats["non_positive_price_or_qty_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['non_positive_price_or_qty_count']} row(s) with non-positive price or qty"
        )

    if stats["crossed_or_locked_book_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['crossed_or_locked_book_count']} crossed/locked book row(s)"
        )

    if stats["obi_out_of_bounds_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['obi_out_of_bounds_count']} row(s) with OBI outside [-1, 1]"
        )

    if stats["microprice_out_of_bounds_count"] > 0:
        status = AuditStatus.FAIL
        issues.append(
            f"FAIL: Found {stats['microprice_out_of_bounds_count']} row(s) with microprice outside [best_bid, best_ask]"
        )

    return AuditResult(
        name="DOMAIN_INVARIANTS",
        status=status,
        metrics=stats,
        issues=issues,
    )


def check_latency(lf: pl.LazyFrame) -> AuditResult:
    """Group 5: End-to-end receive latency distribution and clock skew detection."""
    df = (
        lf.with_columns(
            (pl.col("local_time_ms") - pl.col("event_time_ms")).alias("lat_ms")
        )
        .select(
            pl.col("lat_ms").min().alias("lat_min_ms"),
            pl.col("lat_ms").quantile(0.05).alias("lat_p05_ms"),
            pl.col("lat_ms").median().alias("lat_p50_ms"),
            pl.col("lat_ms").quantile(0.95).alias("lat_p95_ms"),
            pl.col("lat_ms").quantile(0.99).alias("lat_p99_ms"),
            pl.col("lat_ms").max().alias("lat_max_ms"),
            (pl.col("lat_ms") < 0).sum().alias("negative_lat_count"),
            (pl.col("lat_ms") > 1_000).sum().alias("over_1s_lat_count"),
        )
        .collect()
    )

    stats = df.row(0, named=True)

    status = AuditStatus.PASS
    issues: list[str] = []

    if stats["negative_lat_count"] > 0:
        status = AuditStatus.WARN
        issues.append(
            f"WARN: Found {stats['negative_lat_count']} row(s) with negative latency (local clock behind exchange / clock skew)"
        )

    if stats["lat_p95_ms"] is not None and stats["lat_p95_ms"] > 500:
        status = AuditStatus.WARN
        issues.append(
            f"WARN: High p95 latency ({stats['lat_p95_ms']:.1f} ms) - check network load or clock drift"
        )

    return AuditResult(
        name="LATENCY",
        status=status,
        metrics=stats,
        issues=issues,
    )


def check_hourly_coverage(lf: pl.LazyFrame) -> pl.DataFrame:
    """Group 6: Hourly UTC coverage, resync count, median/p95 latency, and max gap."""
    return (
        lf.sort(["event_time_ms", "last_update_id"])
        .with_columns(
            pl.from_epoch(pl.col("event_time_ms"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("utc_dt"),
            (pl.col("local_time_ms") - pl.col("event_time_ms")).alias("lat_ms"),
            pl.col("event_time_ms").diff().alias("dt_ms"),
        )
        .with_columns(
            pl.col("utc_dt").dt.date().alias("utc_date"),
            pl.col("utc_dt").dt.hour().alias("utc_hour"),
        )
        .group_by(["utc_date", "utc_hour"])
        .agg(
            pl.len().alias("rows"),
            pl.col("is_resync").sum().alias("resyncs"),
            pl.col("lat_ms").median().alias("median_lat_ms"),
            pl.col("lat_ms").quantile(0.95).alias("p95_lat_ms"),
            pl.col("dt_ms").max().alias("max_gap_ms"),
        )
        .sort(["utc_date", "utc_hour"])
        .collect()
    )


def _format_metric_value(value: Any) -> str:
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.4f}"
    return str(value)


def print_report(results: list[AuditResult], hourly_df: pl.DataFrame) -> AuditStatus:
    """Print structured audit summary, hourly coverage table, and overall verdict."""
    print("=" * 72)
    print("MINI-ORDERBOOK DATA QUALITY AUDIT REPORT")
    print("=" * 72)

    for res in results:
        print(f"\n[{res.status.name}] {res.name}")
        print("-" * 72)
        for key, value in res.metrics.items():
            if isinstance(value, list):
                print(f"  {key}:")
                for item in value:
                    print(f"    - {item}")
            else:
                print(f"  {key:<32}: {_format_metric_value(value)}")

        if res.issues:
            print("  Issues:")
            for issue in res.issues:
                print(f"    * {issue}")

    print("\n" + "=" * 72)
    print("HOURLY COVERAGE (UTC)")
    print("=" * 72)
    with pl.Config(tbl_rows=-1, tbl_cols=-1, tbl_width_chars=120):
        print(hourly_df)

    overall = AuditStatus(max(r.status.value for r in results)) if results else AuditStatus.FAIL
    print("\n" + "=" * 72)
    print(f"OVERALL VERDICT: {overall.name}")
    print("=" * 72)
    return overall


def parse_args() -> argparse.Namespace:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Run Data Quality Audit on collected Mini-Orderbook Parquet features."
    )
    parser.add_argument(
        "--symbol",
        default="BTCUSDT",
        help="Trading symbol folder under data/features/ (default: BTCUSDT)",
    )
    parser.add_argument(
        "--path",
        type=Path,
        default=None,
        help="Optional explicit directory to audit (overrides --symbol).",
    )
    args = parser.parse_args()
    if args.path is None:
        args.path = root / "data" / "features" / f"symbol={args.symbol}"
    return args


def main() -> None:
    args = parse_args()
    base_dir: Path = args.path

    print(f"Auditing directory: {base_dir}")
    lf = load_features(base_dir)

    results = [
        check_integrity(lf, base_dir),
        check_monotonicity(lf),
        check_gaps_and_resync(lf),
        check_domain_invariants(lf),
        check_latency(lf),
    ]
    hourly_df = check_hourly_coverage(lf)

    overall = print_report(results, hourly_df)
    if overall == AuditStatus.FAIL:
        sys.exit(1)


if __name__ == "__main__":
    main()