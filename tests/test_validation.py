"""Unit tests for validator rules. These are the cheapest tests in the
repo and they catch ~80% of bad-feed regressions."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from src.common.schemas import RawHolding
from src.processing.validator import _isin_checksum_ok, _validate


def _raw(**overrides) -> RawHolding:
    base = dict(
        business_date=date(2026, 5, 18),
        fund_id="FUND_0001",
        custodian_id="SSB",
        isin="US0378331005",        # AAPL — real, checksum-valid
        quantity=Decimal("100"),
        price_local=Decimal("178.5"),
        price_ccy="USD",
        price_source="BBG",
        source_feed="FILE",
        received_at=datetime.now(timezone.utc),
    )
    base.update(overrides)
    return RawHolding(**base)


def test_good_row_passes():
    ok, reason, _ = _validate(_raw())
    assert ok and reason is None


def test_bad_isin_rejected():
    ok, reason, _ = _validate(_raw(isin="US1234567890"))
    assert not ok and reason == "BAD_ISIN"


def test_unknown_ccy_rejected():
    ok, reason, _ = _validate(_raw(price_ccy="XYZ"))
    assert not ok and reason == "UNKNOWN_CCY"


def test_negative_price_rejected():
    ok, reason, _ = _validate(_raw(price_local=Decimal("-1")))
    assert not ok and reason == "NEGATIVE_PRICE"


def test_huge_quantity_rejected():
    ok, reason, _ = _validate(_raw(quantity=Decimal("1e13")))
    assert not ok and reason == "QTY_OUT_OF_RANGE"


def test_partition_key_is_fund_custodian():
    assert _raw().partition_key() == "FUND_0001:SSB"


@pytest.mark.parametrize(
    "isin,ok",
    [
        ("US0378331005", True),       # AAPL
        ("GB0002634946", True),       # BAE Systems
        ("US0378331004", False),      # wrong checksum
        ("TOOSHORT", False),
    ],
)
def test_isin_checksum(isin, ok):
    assert _isin_checksum_ok(isin) is ok
