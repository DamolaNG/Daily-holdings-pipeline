"""Final stage: holdings.enriched.{date}  ->  Snowflake fact_holdings.

Batches of N rows go to staging.fact_holdings_stg via the bulk-insert
endpoint, then a single MERGE moves them into core.fact_holdings keyed
on holding_id. The MERGE is what makes replays safe: re-running a day
overwrites the same holding_ids instead of duplicating them.

We commit Kafka offsets only after the MERGE succeeds — that's
at-least-once delivery with idempotent downstream writes, which in
practice gives us effectively-once semantics for the fact table.
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Iterable

import typer
from dotenv import load_dotenv

from src.common.kafka_utils import drain_batch, make_consumer, topic_for
from src.common.schemas import EnrichedHolding
from src.common.snowflake_client import connect

app = typer.Typer(add_completion=False)
log = logging.getLogger("sink")

ENR_TOPIC = "holdings.enriched.{business_date}"

INSERT_STG = """
INSERT INTO staging.fact_holdings_stg (
    holding_id, date_key, fund_key, custodian_key, security_key,
    quantity, market_value_local, market_value_base,
    fx_rate_to_base, price_local, price_source,
    custodian_lot_id, source_file, kafka_offset
)
SELECT
    column1, column2, column3, column4, column5,
    column6, column7, column8,
    column9, column10, column11,
    column12, column13, column14
FROM VALUES %s
"""

MERGE_INTO_FACT = """
MERGE INTO core.fact_holdings tgt
USING (
    SELECT * FROM staging.fact_holdings_stg WHERE date_key = %(date_key)s
) src
ON tgt.holding_id = src.holding_id
WHEN MATCHED THEN UPDATE SET
    quantity            = src.quantity,
    market_value_local  = src.market_value_local,
    market_value_base   = src.market_value_base,
    fx_rate_to_base     = src.fx_rate_to_base,
    price_local         = src.price_local,
    price_source        = src.price_source,
    custodian_lot_id    = src.custodian_lot_id,
    source_file         = src.source_file,
    kafka_offset        = src.kafka_offset,
    loaded_at           = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    holding_id, date_key, fund_key, custodian_key, security_key,
    quantity, market_value_local, market_value_base,
    fx_rate_to_base, price_local, price_source,
    custodian_lot_id, source_file, kafka_offset
) VALUES (
    src.holding_id, src.date_key, src.fund_key, src.custodian_key, src.security_key,
    src.quantity, src.market_value_local, src.market_value_base,
    src.fx_rate_to_base, src.price_local, src.price_source,
    src.custodian_lot_id, src.source_file, src.kafka_offset
)
"""


@app.command()
def run(
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    batch_size: int = typer.Option(int(os.environ.get("PIPELINE_BATCH_SIZE", 5_000))),
) -> None:
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bdate: date = business_date.date()
    date_key = int(bdate.strftime("%Y%m%d"))

    consumer = make_consumer(group_id="snowflake-sink", topics=[topic_for(ENR_TOPIC, bdate)])
    conn = connect()

    load_id = str(uuid.uuid4())
    _audit(conn, load_id, bdate, "RUNNING", rows_loaded=0)

    total = 0
    pending: list[tuple] = []

    def handle(key: bytes, value: bytes) -> None:
        h = EnrichedHolding.model_validate_json(value)
        pending.append((
            h.holding_id, h.date_key, h.fund_key, h.custodian_key, h.security_key,
            float(h.quantity), float(h.market_value_local), float(h.market_value_base),
            float(h.fx_rate_to_base), float(h.price_local), h.price_source,
            h.custodian_lot_id, h.source_file, None,
        ))

    while True:
        n = drain_batch(consumer, batch_size=batch_size, timeout_s=5.0, handler=handle)
        if n == 0:
            log.info("idle: total loaded=%d", total)
            continue

        cur = conn.cursor()
        try:
            cur.execute("BEGIN")
            cur.executemany(
                "INSERT INTO staging.fact_holdings_stg VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                pending,
            )
            cur.execute(MERGE_INTO_FACT, {"date_key": date_key})
            cur.execute(
                "DELETE FROM staging.fact_holdings_stg WHERE date_key = %(d)s",
                {"d": date_key},
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        consumer.commit(asynchronous=False)
        total += len(pending)
        pending.clear()
        _audit(conn, load_id, bdate, "RUNNING", rows_loaded=total)
        log.info("loaded batch: total=%d", total)


def _audit(conn, load_id: str, bdate: date, status: str, *, rows_loaded: int) -> None:
    cur = conn.cursor()
    cur.execute(
        """MERGE INTO ops.load_audit t
           USING (SELECT %(id)s AS load_id) s
           ON t.load_id = s.load_id
           WHEN MATCHED THEN UPDATE SET
               rows_loaded = %(n)s,
               status = %(st)s,
               finished_at = CASE WHEN %(st)s = 'RUNNING' THEN NULL ELSE CURRENT_TIMESTAMP() END
           WHEN NOT MATCHED THEN INSERT (load_id, business_date, custodian_id, rows_loaded, started_at, status)
           VALUES (%(id)s, %(d)s, 'ALL', %(n)s, CURRENT_TIMESTAMP(), %(st)s)""",
        {"id": load_id, "d": bdate, "n": rows_loaded, "st": status},
    )
    conn.commit()


if __name__ == "__main__":
    app()
