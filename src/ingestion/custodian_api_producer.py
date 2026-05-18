"""Producer for API custodians (JPMC, STATE_STREET).

These give a paginated REST endpoint:
  GET /v1/positions?as_of={YYYY-MM-DD}&page={n}&page_size=10000

We page through, parse to `RawHolding`, publish to the same daily
raw topic. Identical Kafka key strategy means file-sourced and
API-sourced holdings interleave naturally and downstream workers
don't care which feed a row came from.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal

import httpx
import typer

from src.common.kafka_utils import make_producer, publish, topic_for
from src.common.schemas import ProducerHeartbeat, RawHolding

app = typer.Typer(add_completion=False)

RAW_TOPIC = "holdings.raw.{business_date}"
CTRL_TOPIC = "holdings.control.{business_date}"
PAGE_SIZE = 10_000

# Per-custodian endpoint config. In prod this came from Vault; here
# just a literal so the file reads cleanly.
ENDPOINTS = {
    "JPMC":         "https://api.custody.jpmc.example/v1/positions",
    "STATE_STREET": "https://api.statestreet.example/positions/v3",
}


@app.command()
def run(
    custodian_id: str = typer.Option(...),
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    api_token: str = typer.Option(..., envvar="CUSTODIAN_API_TOKEN"),
) -> None:
    bdate: date = business_date.date()
    endpoint = ENDPOINTS[custodian_id]

    producer = make_producer(client_id=f"api-prod-{custodian_id}")
    raw_topic = topic_for(RAW_TOPIC, bdate)
    ctrl_topic = topic_for(CTRL_TOPIC, bdate)

    emitted = 0
    with httpx.Client(timeout=30, headers={"Authorization": f"Bearer {api_token}"}) as cx:
        page = 1
        while True:
            r = cx.get(endpoint, params={"as_of": bdate.isoformat(), "page": page, "page_size": PAGE_SIZE})
            r.raise_for_status()
            body = r.json()
            for row in body["positions"]:
                holding = RawHolding(
                    business_date=bdate,
                    fund_id=row["fundCode"],
                    custodian_id=custodian_id,
                    isin=row["instrument"]["isin"],
                    quantity=Decimal(row["quantity"]),
                    price_local=Decimal(row["price"]["amount"]),
                    price_ccy=row["price"]["currency"],
                    price_source=row["price"].get("source", "CUST"),
                    custodian_lot_id=row.get("lotId"),
                    source_feed="API",
                    received_at=datetime.now(timezone.utc),
                )
                publish(producer, raw_topic, holding.partition_key(), holding)
                emitted += 1
            if not body.get("hasNext"):
                break
            page += 1

    publish(producer, ctrl_topic, custodian_id, ProducerHeartbeat(
        business_date=bdate,
        custodian_id=custodian_id,
        feed_type="API",
        rows_emitted=emitted,
        finished=True,
        emitted_at=datetime.now(timezone.utc),
    ))
    producer.flush(timeout=30)
    typer.echo(f"{custodian_id}: emitted {emitted} rows to {raw_topic}")


if __name__ == "__main__":
    app()
