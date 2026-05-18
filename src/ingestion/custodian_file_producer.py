"""Producer for file-drop custodians (SSB, BNYM, NORTHERN).

Custodians drop CSV files into an SFTP landing zone, named
`{custodian_id}_{YYYYMMDD}_holdings.csv`. We tail that directory,
parse each row into a `RawHolding`, and publish it to
`holdings.raw.{YYYYMMDD}` keyed on `fund_id:custodian_id`.

A heartbeat goes to `holdings.control.{YYYYMMDD}` every 10 k rows
plus one final `finished=True` heartbeat so the orchestrator knows
the producer didn't just hang.
"""

from __future__ import annotations

import csv
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import typer

from src.common.kafka_utils import make_producer, publish, topic_for
from src.common.schemas import ProducerHeartbeat, RawHolding

app = typer.Typer(add_completion=False)

RAW_TOPIC = "holdings.raw.{business_date}"
CTRL_TOPIC = "holdings.control.{business_date}"
HEARTBEAT_EVERY = 10_000


@app.command()
def run(
    custodian_id: str = typer.Option(...),
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    landing_dir: Path = typer.Option(Path("./landing")),
) -> None:
    bdate: date = business_date.date()
    src = landing_dir / f"{custodian_id}_{bdate:%Y%m%d}_holdings.csv"
    if not src.exists():
        typer.echo(f"no file at {src}", err=True)
        raise typer.Exit(2)

    producer = make_producer(client_id=f"file-prod-{custodian_id}")
    raw_topic = topic_for(RAW_TOPIC, bdate)
    ctrl_topic = topic_for(CTRL_TOPIC, bdate)

    emitted = 0
    with src.open() as fh:
        for row in csv.DictReader(fh):
            holding = RawHolding(
                business_date=bdate,
                fund_id=row["fund_id"],
                custodian_id=custodian_id,
                isin=row["isin"],
                quantity=Decimal(row["quantity"]),
                price_local=Decimal(row["price"]),
                price_ccy=row["price_ccy"],
                price_source=row.get("price_source", "CUST"),
                custodian_lot_id=row.get("lot_id"),
                source_file=src.name,
                source_feed="FILE",
                received_at=datetime.now(timezone.utc),
            )
            publish(producer, raw_topic, holding.partition_key(), holding)
            emitted += 1
            if emitted % HEARTBEAT_EVERY == 0:
                _heartbeat(producer, ctrl_topic, custodian_id, bdate, emitted, finished=False)

    _heartbeat(producer, ctrl_topic, custodian_id, bdate, emitted, finished=True)
    producer.flush(timeout=30)
    typer.echo(f"{custodian_id}: emitted {emitted} rows to {raw_topic}")


def _heartbeat(producer, ctrl_topic, custodian_id, bdate, count, *, finished):
    hb = ProducerHeartbeat(
        business_date=bdate,
        custodian_id=custodian_id,
        feed_type="FILE",
        rows_emitted=count,
        finished=finished,
        emitted_at=datetime.now(timezone.utc),
    )
    publish(producer, ctrl_topic, custodian_id, hb)


if __name__ == "__main__":
    app()
