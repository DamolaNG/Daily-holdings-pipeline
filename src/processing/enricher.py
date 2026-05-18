"""Consumes holdings.validated.{date}, joins to dim_*, applies FX,
publishes holdings.enriched.{date}.

Three reference caches sit in front of Snowflake so we don't hammer
the warehouse 2 M times a day:

  - fund_lookup:     fund_id      -> (fund_key, base_ccy)
  - custodian_lookup custodian_id -> custodian_key
  - security_lookup  isin         -> security_key
  - fx_rates         (ccy_from, ccy_to, date) -> rate

Caches are populated at startup from a single SELECT per dim table.
At ~500 funds / ~5 custodians / ~50 k active securities, that's tiny.
We refresh securities periodically (new ISINs trickle in mid-day).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Iterable

import typer
from dotenv import load_dotenv

from src.common.kafka_utils import drain_batch, make_consumer, make_producer, publish, topic_for
from src.common.schemas import EnrichedHolding, ValidatedHolding
from src.common.snowflake_client import connect

app = typer.Typer(add_completion=False)
log = logging.getLogger("enricher")

VAL_TOPIC = "holdings.validated.{business_date}"
ENR_TOPIC = "holdings.enriched.{business_date}"

SECURITY_REFRESH_S = 900


class RefCache:
    funds: dict[str, tuple[int, str]] = {}            # fund_id -> (fund_key, base_ccy)
    custodians: dict[str, int] = {}                   # custodian_id -> custodian_key
    securities: dict[str, int] = {}                   # isin -> security_key
    fx: dict[tuple[str, str, date], Decimal] = {}     # (from, to, d) -> rate
    securities_loaded_at: float = 0.0


def _load_dims(business_date: date) -> None:
    conn = connect()
    cur = conn.cursor()

    cur.execute("SELECT fund_id, fund_key, base_ccy FROM core.dim_fund WHERE is_current")
    RefCache.funds = {fid: (fk, ccy) for fid, fk, ccy in cur.fetchall()}

    cur.execute("SELECT custodian_id, custodian_key FROM core.dim_custodian WHERE is_active")
    RefCache.custodians = dict(cur.fetchall())

    _refresh_securities()

    cur.execute(
        """SELECT ccy_from, ccy_to, rate
           FROM core.dim_fx_rate
           WHERE rate_date = %s""",
        (business_date,),
    )
    RefCache.fx = {(f, t, business_date): Decimal(str(r)) for f, t, r in cur.fetchall()}

    log.info(
        "ref loaded: funds=%d custodians=%d securities=%d fx_pairs=%d",
        len(RefCache.funds), len(RefCache.custodians),
        len(RefCache.securities), len(RefCache.fx),
    )


def _refresh_securities() -> None:
    conn = connect()
    cur = conn.cursor()
    cur.execute("SELECT isin, security_key FROM core.dim_security WHERE is_current")
    RefCache.securities = dict(cur.fetchall())
    RefCache.securities_loaded_at = time.monotonic()


def _holding_id(v: ValidatedHolding) -> str:
    raw = f"{v.business_date}|{v.fund_id}|{v.custodian_id}|{v.isin}|{v.custodian_lot_id or ''}"
    return hashlib.sha1(raw.encode()).hexdigest()


def _fx(business_date: date, ccy_from: str, ccy_to: str) -> Decimal:
    if ccy_from == ccy_to:
        return Decimal("1")
    rate = RefCache.fx.get((ccy_from, ccy_to, business_date))
    if rate is None:
        # try inverse
        inv = RefCache.fx.get((ccy_to, ccy_from, business_date))
        if inv is not None and inv != 0:
            return Decimal("1") / inv
        raise KeyError(f"missing fx {ccy_from}->{ccy_to} on {business_date}")
    return rate


@app.command()
def run(
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    batch_size: int = typer.Option(int(os.environ.get("PIPELINE_BATCH_SIZE", 5_000))),
) -> None:
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bdate: date = business_date.date()

    _load_dims(bdate)

    val_topic = topic_for(VAL_TOPIC, bdate)
    enr_topic = topic_for(ENR_TOPIC, bdate)

    consumer = make_consumer(group_id="enricher", topics=[val_topic])
    producer = make_producer(client_id="enricher")

    n_in, n_out, n_drop = 0, 0, 0
    date_key = int(bdate.strftime("%Y%m%d"))

    def handle(key: bytes, value: bytes) -> None:
        nonlocal n_in, n_out, n_drop
        n_in += 1
        v = ValidatedHolding.model_validate_json(value)

        fund = RefCache.funds.get(v.fund_id)
        if fund is None:
            log.warning("drop: unknown fund %s", v.fund_id)
            n_drop += 1
            return
        fund_key, base_ccy = fund

        cust_key = RefCache.custodians.get(v.custodian_id)
        if cust_key is None:
            log.warning("drop: unknown custodian %s", v.custodian_id)
            n_drop += 1
            return

        sec_key = RefCache.securities.get(v.isin)
        if sec_key is None and (time.monotonic() - RefCache.securities_loaded_at) > SECURITY_REFRESH_S:
            _refresh_securities()
            sec_key = RefCache.securities.get(v.isin)
        if sec_key is None:
            log.warning("drop: unknown security %s", v.isin)
            n_drop += 1
            return

        try:
            fx_rate = _fx(bdate, v.price_ccy, base_ccy)
        except KeyError as exc:
            log.warning("drop: %s", exc)
            n_drop += 1
            return

        mv_local = v.quantity * v.price_local
        mv_base = mv_local * fx_rate

        enriched = EnrichedHolding(
            **v.model_dump(),
            fund_key=fund_key,
            custodian_key=cust_key,
            security_key=sec_key,
            date_key=date_key,
            fx_rate_to_base=fx_rate,
            market_value_local=mv_local,
            market_value_base=mv_base,
            fund_base_ccy=base_ccy,
            holding_id=_holding_id(v),
        )
        publish(producer, enr_topic, v.partition_key(), enriched)
        n_out += 1

    while True:
        n = drain_batch(consumer, batch_size=batch_size, timeout_s=2.0, handler=handle)
        if n == 0:
            log.info("idle: in=%d out=%d drop=%d", n_in, n_out, n_drop)
            continue
        producer.flush(timeout=30)
        consumer.commit(asynchronous=False)
        log.info("batch: in=%d out=%d drop=%d", n_in, n_out, n_drop)


if __name__ == "__main__":
    app()
