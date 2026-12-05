from types import SimpleNamespace
import pytest

from src.connector.base import BaseExchangeConnector
from src.connector.binance_spot import BinanceSpotConnector
from src.orderbook.model import OrderbookDiff, OrderbookSnapshot, PriceLevel


SCALE = 100_000_000


def make_connector(symbol: str = "BTCUSDT", scale: int = SCALE) -> BinanceSpotConnector:
    config = SimpleNamespace(symbol=symbol, scale=scale)
    return BinanceSpotConnector(config)


# 1. Test scale_to_int
def test_scale_to_int_decimal_avoids_float_bug():
    assert BaseExchangeConnector.scale_to_int("19.99", SCALE) == 1_999_000_000
    assert BaseExchangeConnector.scale_to_int("65432.12", SCALE) == 6_543_212_000_000


def test_scale_to_int_integer_trailing_zeros_and_scientific():
    assert BaseExchangeConnector.scale_to_int("0", SCALE) == 0
    assert BaseExchangeConnector.scale_to_int("100", SCALE) == 10_000_000_000
    assert BaseExchangeConnector.scale_to_int("15.4400000000", SCALE) == 1_544_000_000
    assert BaseExchangeConnector.scale_to_int("1e-8", SCALE) == 1


def test_scale_to_int_vietnam_locale():
    assert (
        BaseExchangeConnector.scale_to_int(
            "1.250.000,50", 100, decimal_sep=",", thousands_sep="."
        )
        == 125_000_050
    )


def test_scale_to_int_rejects_precision_loss():
    with pytest.raises(ValueError):
        BaseExchangeConnector.scale_to_int("15.4440000000004", SCALE)


@pytest.mark.parametrize(
    "bad_val, bad_scale",
    [("", SCALE), ("   ", SCALE), ("NaN", SCALE), ("Infinity", SCALE), ("10.5", 0)],
)
def test_scale_to_int_rejects_invalid_inputs(bad_val, bad_scale):
    with pytest.raises(ValueError):
        BaseExchangeConnector.scale_to_int(bad_val, bad_scale)


# 2. Test parse_snapshot
def test_parse_snapshot_happy_path():
    conn = make_connector()
    raw_snapshot = {
        "lastUpdateId": 1027024,
        "bids": [["65000.50", "1.25"], ["64999.00", "0.5"]],
        "asks": [["65001.00", "2.0"]],
    }

    snap = conn.parse_snapshot(raw_snapshot, local_time_ms=1700000000000)

    assert isinstance(snap, OrderbookSnapshot)
    assert snap.final_update_id == 1027024
    assert snap.local_time_ms == 1700000000000
    assert isinstance(snap.bids, tuple) and isinstance(snap.asks, tuple)
    assert snap.bids == (
        PriceLevel(6_500_050_000_000, 125_000_000),
        PriceLevel(6_499_900_000_000, 50_000_000),
    )
    assert snap.asks == (PriceLevel(6_500_100_000_000, 200_000_000),)


def test_parse_snapshot_negative_time_raises():
    conn = make_connector()
    raw_snapshot = {"lastUpdateId": 10, "bids": [["100", "1"]], "asks": [["101", "1"]]}
    with pytest.raises(ValueError):
        conn.parse_snapshot(raw_snapshot, local_time_ms=-1)


def test_parse_snapshot_missing_key_raises():
    conn = make_connector()
    with pytest.raises(KeyError):
        conn.parse_snapshot({"bids": [], "asks": []}, local_time_ms=1000)


# 3. Test parse_diff
def test_parse_diff_happy_path_including_zero_qty():
    conn = make_connector()
    raw_diff = {
        "e": "depthUpdate",
        "E": 1700000000100,
        "s": "BTCUSDT",
        "U": 157,
        "u": 160,
        "b": [["65000.50", "0.00000000"]],
        "a": [["65001.25", "3.5"]],
    }

    diff = conn.parse_diff(raw_diff, local_time_ms=1700000000120)

    assert isinstance(diff, OrderbookDiff)
    assert diff.first_update_id == 157
    assert diff.final_update_id == 160
    assert diff.exchange_time_ms == 1700000000100
    assert diff.local_time_ms == 1700000000120
    assert isinstance(diff.bids, tuple) and isinstance(diff.asks, tuple)
    assert diff.bids == (PriceLevel(6_500_050_000_000, 0),)
    assert diff.asks == (PriceLevel(6_500_125_000_000, 350_000_000),)


def test_parse_diff_rejects_wrong_event_type():
    conn = make_connector()
    raw_agg_trade = {
        "e": "aggTrade",
        "E": 1700000000100,
        "s": "BTCUSDT",
        "a": 12345,
        "p": "65000.00",
        "q": "0.1",
    }
    with pytest.raises(ValueError):
        conn.parse_diff(raw_agg_trade, local_time_ms=1700000000120)


def test_parse_diff_rejects_wrong_symbol():
    conn = make_connector(symbol="BTCUSDT")
    raw_diff = {
        "e": "depthUpdate",
        "E": 1700000000100,
        "s": "ETHUSDT",
        "U": 157,
        "u": 160,
        "b": [],
        "a": [],
    }
    with pytest.raises(ValueError):
        conn.parse_diff(raw_diff, local_time_ms=1700000000120)


def test_parse_diff_negative_time_raises():
    conn = make_connector()
    raw_diff = {
        "e": "depthUpdate",
        "E": 1700000000100,
        "s": "BTCUSDT",
        "U": 157,
        "u": 160,
        "b": [],
        "a": [],
    }
    with pytest.raises(ValueError):
        conn.parse_diff(raw_diff, local_time_ms=-5)