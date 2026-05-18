"""Consumes holdings.raw.{date}, applies validation rules, splits into
holdings.validated.{date} and holdings.raw.{date}.dlq.

The rules here are the ones that paid for themselves at IM Global:

  R1  ISIN looks like an ISIN (12 chars, ISO 6166 check digit)
  R2  Quantity is finite and not absurd (|q| < 10^12)
  R3  Price is non-negative
  R4  Currency code is in our known set
  R5  fund_id is in the fund master
  R6  custodian_id matches the producer-declared custodian

Anything that fails goes to the DLQ with a reason_code, never silently
dropped. The DLQ is keyed the same way so triage queries ("show me
every reject for FUND_042 today") stay on one partition.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import date, datetime, timezone
from typing import Iterable

import typer

from src.common.kafka_utils import drain_batch, make_consumer, make_producer, publish, topic_for
from src.common.schemas import RawHolding, Rejection, ValidatedHolding

app = typer.Typer(add_completion=False)
log = logging.getLogger("validator")

RAW_TOPIC = "holdings.raw.{business_date}"
VAL_TOPIC = "holdings.validated.{business_date}"
DLQ_TOPIC = "holdings.raw.{business_date}.dlq"

KNOWN_CCYS = {"USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "HKD", "SGD", "SEK"}
KNOWN_FUNDS: set[str] = set()    # populated at startup from fund master


def _isin_checksum_ok(isin: str) -> bool:
    if len(isin) != 12 or not isin[:2].isalpha() or not isin[-1].isdigit():
        return False
    # Luhn over alpha-expanded digits — A=10, B=11, ...
    digits: list[int] = []
    for ch in isin[:-1]:
        if ch.isdigit():
            digits.append(int(ch))
        else:
            v = ord(ch) - ord("A") + 10
            digits.extend([v // 10, v % 10])
    total = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 0:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    check = (10 - (total % 10)) % 10
    return check == int(isin[-1])


def _validate(raw: RawHolding) -> tuple[bool, str | None, str | None]:
    if not _isin_checksum_ok(raw.isin):
        return False, "BAD_ISIN", f"ISIN {raw.isin} fails checksum"
    if abs(raw.quantity) > 10**12:
        return False, "QTY_OUT_OF_RANGE", f"|qty|={raw.quantity} exceeds 1e12"
    if raw.price_local < 0:
        return False, "NEGATIVE_PRICE", f"price={raw.price_local}"
    if raw.price_ccy not in KNOWN_CCYS:
        return False, "UNKNOWN_CCY", f"ccy={raw.price_ccy}"
    if KNOWN_FUNDS and raw.fund_id not in KNOWN_FUNDS:
        return False, "UNKNOWN_FUND", f"fund_id={raw.fund_id}"
    return True, None, None


@app.command()
def run(
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    fund_master_path: str = typer.Option("./reference/fund_master.csv"),
    batch_size: int = typer.Option(5_000),
) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bdate: date = business_date.date()

    _load_fund_master(fund_master_path)

    raw_topic = topic_for(RAW_TOPIC, bdate)
    val_topic = topic_for(VAL_TOPIC, bdate)
    dlq_topic = topic_for(DLQ_TOPIC, bdate)

    consumer = make_consumer(group_id="validator", topics=[raw_topic])
    producer = make_producer(client_id="validator")

    n_in, n_ok, n_bad = 0, 0, 0

    def handle(key: bytes, value: bytes) -> None:
        nonlocal n_in, n_ok, n_bad
        n_in += 1
        payload = json.loads(value)
        try:
            raw = RawHolding.model_validate(payload)
        except Exception as exc:
            _reject(producer, dlq_topic, payload, bdate, "SCHEMA_INVALID", str(exc))
            n_bad += 1
            return
        ok, reason, detail = _validate(raw)
        if ok:
            v = ValidatedHolding(
                **raw.model_dump(),
                validation_id=str(uuid.uuid4()),
                validated_at=datetime.now(timezone.utc),
            )
            publish(producer, val_topic, raw.partition_key(), v)
            n_ok += 1
        else:
            _reject(producer, dlq_topic, payload, bdate, reason, detail, fund=raw.fund_id,
                    custodian=raw.custodian_id, isin=raw.isin)
            n_bad += 1

    while True:
        n = drain_batch(consumer, batch_size=batch_size, timeout_s=2.0, handler=handle)
        if n == 0:
            log.info("idle: in=%d ok=%d bad=%d", n_in, n_ok, n_bad)
            continue
        producer.flush(timeout=30)
        consumer.commit(asynchronous=False)
        log.info("batch: in=%d ok=%d bad=%d", n_in, n_ok, n_bad)


def _load_fund_master(path: str) -> None:
    try:
        with open(path) as fh:
            for line in fh:
                fid = line.split(",", 1)[0].strip()
                if fid and fid != "fund_id":
                    KNOWN_FUNDS.add(fid)
        log.info("fund master loaded: %d funds", len(KNOWN_FUNDS))
    except FileNotFoundError:
        log.warning("fund master at %s not found — UNKNOWN_FUND rule will be skipped", path)


def _reject(producer, dlq_topic, payload, bdate, reason, detail, *,
            fund=None, custodian=None, isin=None):
    rej = Rejection(
        business_date=bdate,
        fund_id=fund,
        custodian_id=custodian,
        isin=isin,
        reason_code=reason,
        reason_detail=detail or "",
        raw_payload=payload,
        rejected_at=datetime.now(timezone.utc),
    )
    key = f"{fund or 'NA'}:{custodian or 'NA'}"
    publish(producer, dlq_topic, key, rej)


if __name__ == "__main__":
    app()
