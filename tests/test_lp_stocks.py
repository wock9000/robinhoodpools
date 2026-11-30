"""Tokenized-stock anchors age only while the stock market is open."""
from datetime import datetime
from zoneinfo import ZoneInfo

from rhpools.lp_stocks import TOKENIZED_STOCKS, anchor_expiry, is_tokenized_stock, open_seconds

NVDA = "0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec"


def at(*parts):
    return int(datetime(*parts, tzinfo=ZoneInfo("America/New_York")).timestamp())


def test_known_stock_tokens():
    assert is_tokenized_stock(NVDA) and is_tokenized_stock(NVDA.upper().replace("0X", "0x"))
    assert not is_tokenized_stock("0x0bd7d308f8e1639fab988df18a8011f41eacad73")  # WETH
    assert len(TOKENIZED_STOCKS) > 100


def test_open_seconds_skip_the_weekend_closure():
    assert open_seconds(at(2026, 11, 27, 19, 58), at(2026, 11, 29, 12)) == 120
    assert open_seconds(at(2026, 11, 27, 19, 58), at(2026, 11, 29, 20, 4)) == 360
    assert open_seconds(at(2026, 11, 25, 10), at(2026, 11, 25, 10, 5)) == 300


def test_anchor_expiry_crosses_the_closure():
    assert anchor_expiry(NVDA, at(2026, 11, 27, 19, 58), 300) == at(2026, 11, 29, 20, 3)
    assert anchor_expiry(NVDA, at(2026, 11, 25, 10), 300) == at(2026, 11, 25, 10, 5)
    assert anchor_expiry("0x" + "12" * 20, 1_000, 300) == 1_300
