"""Pydantic models that travel through Kafka.

Three stages, three shapes:

- RawHolding         what producers write after parsing a custodian feed
- ValidatedHolding   raw + a validation_id, only emitted if all checks pass
- EnrichedHolding    validated + dimension surrogate keys and FX-adjusted values

Splitting the shapes (vs. a single nullable mega-model) makes each
worker's contract obvious and lets the validator reject early without
half-built rows leaking downstream.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator


AssetClass = Literal["EQUITY", "BOND", "FX", "DERIV", "CASH"]
FeedType = Literal["FILE", "API"]


class RawHolding(BaseModel):
    """A single position line as parsed off a custodian feed."""

    business_date: date
    fund_id: str = Field(min_length=1, max_length=16)
    custodian_id: str = Field(min_length=1, max_length=16)
    isin: str = Field(min_length=12, max_length=12)
    quantity: Decimal
    price_local: Decimal
    price_ccy: str = Field(min_length=3, max_length=3)
    price_source: str
    custodian_lot_id: Optional[str] = None

    # lineage
    source_file: Optional[str] = None
    source_feed: FeedType
    received_at: datetime

    @field_validator("isin")
    @classmethod
    def _isin_upper(cls, v: str) -> str:
        return v.upper()

    @field_validator("fund_id", "custodian_id", "price_ccy")
    @classmethod
    def _strip_upper(cls, v: str) -> str:
        return v.strip().upper()

    def partition_key(self) -> str:
        """Kafka key — see config/topics.yml. Same fund+custodian always
        hashes to the same partition, which keeps consumer-side joins local."""
        return f"{self.fund_id}:{self.custodian_id}"


class ValidatedHolding(RawHolding):
    validation_id: str
    validated_at: datetime


class EnrichedHolding(ValidatedHolding):
    # surrogate keys looked up against dim_*
    fund_key: int
    custodian_key: int
    security_key: int
    date_key: int

    # FX-adjusted figures
    fx_rate_to_base: Decimal
    market_value_local: Decimal
    market_value_base: Decimal
    fund_base_ccy: str

    # stable per-row id used as PK in fact_holdings (idempotent re-load)
    holding_id: str


class Rejection(BaseModel):
    business_date: date
    fund_id: Optional[str]
    custodian_id: Optional[str]
    isin: Optional[str]
    reason_code: str
    reason_detail: str
    raw_payload: dict
    rejected_at: datetime


class ProducerHeartbeat(BaseModel):
    business_date: date
    custodian_id: str
    feed_type: FeedType
    rows_emitted: int
    finished: bool
    emitted_at: datetime
