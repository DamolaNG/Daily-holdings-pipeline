"""Generate a day of synthetic custodian files / API fixtures.

Targets the scale we ran in production:
  500 funds × ~4 000 positions/fund ≈ 2 M rows.

3 file-drop custodians (SSB, BNYM, NORTHERN) split ~70% of the funds;
2 API custodians (JPMC, STATE_STREET) hold the rest. A handful of
funds appear on >1 custodian deliberately, so the recon view has
something to do.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import typer

app = typer.Typer(add_completion=False)

FILE_CUSTODIANS = ["SSB", "BNYM", "NORTHERN"]
API_CUSTODIANS = ["JPMC", "STATE_STREET"]
ALL = FILE_CUSTODIANS + API_CUSTODIANS

CCYS = ["USD", "EUR", "GBP", "JPY", "CHF"]


def _isin(seq: int) -> str:
    # Synthetic but checksum-valid-looking enough for the dev pipeline.
    body = f"US{seq:09d}"
    return body + str(seq % 10)


@app.command()
def main(
    business_date: datetime = typer.Option(..., formats=["%Y-%m-%d"]),
    fund_count: int = typer.Option(500),
    positions_per_fund: int = typer.Option(4_000),
    landing_dir: Path = typer.Option(Path("./landing")),
    api_fixture_dir: Path = typer.Option(Path("./api_fixtures")),
    seed: int = typer.Option(42),
) -> None:
    random.seed(seed)
    landing_dir.mkdir(parents=True, exist_ok=True)
    api_fixture_dir.mkdir(parents=True, exist_ok=True)

    bdate = business_date.date()

    # assign each fund a primary custodian; sprinkle some duplicates
    fund_assignments: dict[str, list[str]] = {}
    for i in range(fund_count):
        fund_id = f"FUND_{i:04d}"
        primary = random.choice(ALL)
        custodians = [primary]
        if random.random() < 0.04:        # 4 % multi-custodian
            second = random.choice([c for c in ALL if c != primary])
            custodians.append(second)
        fund_assignments[fund_id] = custodians

    # bucket rows by custodian
    by_cust: dict[str, list[dict]] = {c: [] for c in ALL}
    for fund_id, custodians in fund_assignments.items():
        for c in custodians:
            for p in range(positions_per_fund // len(custodians)):
                isin = _isin(random.randint(1, 60_000))
                by_cust[c].append({
                    "fund_id": fund_id,
                    "isin": isin,
                    "quantity": f"{random.uniform(-50_000, 250_000):.4f}",
                    "price": f"{random.uniform(0.5, 800):.4f}",
                    "price_ccy": random.choice(CCYS),
                    "price_source": "BBG" if random.random() < 0.8 else "CUST",
                    "lot_id": f"LOT-{random.randint(1, 9_999_999)}",
                })

    for c in FILE_CUSTODIANS:
        path = landing_dir / f"{c}_{bdate:%Y%m%d}_holdings.csv"
        with path.open("w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(by_cust[c][0].keys()))
            w.writeheader()
            w.writerows(by_cust[c])
        typer.echo(f"file: {path}  rows={len(by_cust[c])}")

    for c in API_CUSTODIANS:
        path = api_fixture_dir / f"{c}_{bdate:%Y%m%d}.json"
        # mimic paginated API: chunks of 10 000
        rows = by_cust[c]
        pages = [rows[i:i + 10_000] for i in range(0, len(rows), 10_000)]
        body = [
            {
                "page": i + 1,
                "hasNext": i < len(pages) - 1,
                "positions": [
                    {
                        "fundCode": r["fund_id"],
                        "instrument": {"isin": r["isin"]},
                        "quantity": r["quantity"],
                        "price": {"amount": r["price"], "currency": r["price_ccy"], "source": r["price_source"]},
                        "lotId": r["lot_id"],
                    }
                    for r in page
                ],
            }
            for i, page in enumerate(pages)
        ]
        path.write_text(json.dumps(body, indent=2))
        typer.echo(f"api fixture: {path}  rows={len(rows)} pages={len(pages)}")


if __name__ == "__main__":
    app()
