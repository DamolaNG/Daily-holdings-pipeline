# Daily Holdings Pipeline — Design Study

A walkthrough of the daily holdings pipeline I designed at IM Global
Partner, recreated here at reduced scale so the design calls are
inspectable in code. The repo around this document is a working
miniature of the same architecture.

---

## 1. The problem

Every IM Global team — Risk, Compliance, BI, Operations — needed to
answer the same question every morning: *what do we hold, where, and
what is it worth?* Each team had built its own extract over the years.
Risk pulled directly from one custodian's SFTP; Compliance scraped a
different one's portal; BI ran a nightly job that copied a third
team's spreadsheet. When numbers disagreed — and they did, daily —
nobody could say whose were right.

Underneath, the inputs were the same:

- **5 custodians**: 3 dropped CSV files onto SFTP, 2 exposed REST APIs.
- **500 funds**, each held a few thousand positions per day.
- **~2 million holding rows per business day** in aggregate.
- **Risk, Compliance and BI** as primary consumers, plus ad-hoc PM
  queries.

The brief was to retire the per-team extracts and stand up a single
source of truth.

## 2. Shape of the solution

```
            ┌──────────────┐   ┌──────────────┐
   files ──▶│  producers   │   │  validator   │──▶ DLQ ──▶ rejections
   APIs  ──▶│ (file / API) │──▶│              │──▶ validated
            └──────────────┘   └──────────────┘
                                       │
                                       ▼
                               ┌──────────────┐
                               │   enricher   │   FX + dim_* lookups
                               └──────────────┘
                                       │
                                       ▼
                               ┌──────────────┐
                               │ Snowflake    │   star schema (CORE)
                               │   sink       │   ── consumed by Risk,
                               └──────────────┘      Compliance, BI
```

Kafka in the middle, Snowflake at the end, a star schema as the
contract every consumer sat on. The repo realises each box:
`src/ingestion/*`, `src/processing/validator.py`,
`src/processing/enricher.py`, `src/loader/snowflake_sink.py`.

## 3. The biggest design call: topic and partition layout

This is the choice that paid for itself the most, so it gets its own
section. The full layout lives in [`config/topics.yml`](./config/topics.yml).

### 3.1 Topic-per-business-date

The raw, validated, and enriched topics are all suffixed with the
business date:

```
holdings.raw.20260518
holdings.validated.20260518
holdings.enriched.20260518
holdings.raw.20260518.dlq
holdings.control.20260518
```

Two things this bought us:

1. **Bounded processing windows.** A late custodian file at T+1 09:00
   couldn't smear into the consumers chewing through T+2. Each day was
   its own stream with its own end-of-day. Lag dashboards became
   intelligible: "validator behind on 20260518" is actionable;
   "validator behind on `holdings.raw`" is not.

2. **Day-level resets without collateral damage.** When a custodian
   re-sent yesterday's file at 11pm because they'd discovered a bug,
   we could drop and recreate the affected day's topics, replay, and
   the rest of the pipeline didn't notice. A single rolling topic
   would have forced us to either accept duplicate rows or carry per-
   message tombstoning logic — both of which we tried briefly before
   moving to daily topics.

The trade-off is topic count: 5 topics × N retention days = a lot of
topic metadata over a quarter. We set retention to 72 h on the data
topics, 7 days on the DLQ and control plane. Anything older than that
we'd rebuild from custodian source if asked.

### 3.2 Keying on `fund_id:custodian_id`

Every message gets `key = "{fund_id}:{custodian_id}"`. Kafka's default
partitioner hashes the key, so:

- All rows for FUND_0042 at SSB always go to the same partition.
- A single consumer instance sees the full slice for that key.
- Joins the consumer needs to do — current row vs. prior-day row,
  position vs. fund-level limit, parent fund vs. lot — all stay local.
  No shuffle, no cross-partition coordination.

We considered keying on `isin` (so all rows of a given security are
co-located, useful for security-master enrichment) and rejected it
because:

- Security-master enrichment is read-side, not write-side. A small
  in-memory cache of 50 k ISIN→key entries handles it without paying
  the cost on the partition strategy. See `enricher.py`'s `RefCache`.
- Compliance and Risk's primary unit of analysis is *a fund*, not *a
  security*. Co-locating by fund matched query patterns.

12 partitions per topic at ~2 M rows/day works out to ~167 k
rows/partition. A single Python consumer handled that comfortably in a
few minutes; we ran two replicas of each consumer for headroom, with
KEDA scaling on lag.

### 3.3 The DLQ is a first-class topic

`holdings.raw.{date}.dlq` is keyed the same way as the live topics.
The reason: when ops asks "why is FUND_0042 missing from today's
pack?", the answer is one consumer-group seek on the DLQ partition
for `FUND_0042:*`. Failed rows aren't an afterthought, they're part
of the contract.

Validation rules and reason codes are in
[`src/processing/validator.py`](./src/processing/validator.py).
Six rules; each rejection carries the reason code, detail string, and
the original payload as a VARIANT in `ops.rejections`.

### 3.4 Control plane

`holdings.control.{date}` carries producer heartbeats and final row
counts. This sounds cosmetic; it solved a real ambiguity. Without it,
"zero rows for custodian X" was indistinguishable between "they sent
an empty file" and "our producer died." With heartbeats, the
orchestrator can wait for a `finished=True` from every expected
custodian before declaring the day's load complete.

## 4. The Snowflake star schema

The schema is what made the pipeline *consumable*, which is what
actually retired the per-team extracts. DDL is in
[`sql/02_dimensions.sql`](./sql/02_dimensions.sql) and
[`sql/03_fact_holdings.sql`](./sql/03_fact_holdings.sql).

```
                    ┌──────────────┐
                    │   dim_date   │
                    └──────┬───────┘
                           │
                    ┌──────┴───────┐
                    │              │
        ┌──────────┐│              │┌────────────────┐
        │ dim_fund ├┘              └┤ dim_custodian  │
        └──────────┘                 └────────────────┘
              \                           /
               \      ┌─────────────────┐/
                \    │  fact_holdings   │
                 \   └─────────────────┘
                  \         /
                   \       /
                ┌──────────┐
                │ dim_security │
                └──────────┘
```

### 4.1 Choices that paid off

**Surrogate keys, not natural keys, in the fact.** The fact stores
`fund_key`, `custodian_key`, `security_key`, `date_key` — narrow
integers. Cuts row size, and means a custodian renaming an internal
fund code never touches the fact table.

**SCD type 2 on `dim_fund` and `dim_security`.** Risk has to be able
to reconstruct a historical position *as it was on that date*. If a
security gets reclassified from EQUITY to DERIV mid-year, the
historical exposure number can't silently change underneath them.
`valid_from / valid_to / is_current` columns; the views
(`v_holdings_current`, `v_fund_exposure_daily`) join on `is_current`
so day-to-day usage is unaffected.

**`CLUSTER BY (date_key, fund_key)` on the fact.** Every meaningful
query starts "for this fund on this date." Snowflake micro-partition
pruning is the single biggest lever on warehouse cost; clustering by
the way the data is queried is what makes it work.

**A staging table + MERGE for the load.** The loader writes into
`staging.fact_holdings_stg` and then MERGEs into `core.fact_holdings`
on `holding_id`. This is what makes replays safe — re-running a day
overwrites instead of duplicating. The `holding_id` is a SHA1 over
`(date, fund, custodian, isin, lot_id)`, computed in the enricher.

**Three reconciliation views.** `v_holdings_recon` was the one
Compliance opened first when something looked off — it shows any
fund whose holdings disagreed between two custodians. That view alone
caught two real reconciliation bugs in the first month.

### 4.2 What I'd revisit

- **Asset class as a column on `dim_security`** rather than its own
  dim. We chose this because the asset class taxonomy was small and
  stable; if it had churned more, a real `dim_asset_class` would have
  been worth the join.

- **`dim_fx_rate` is a dimension that behaves like a fact.** It's
  date-keyed and grows daily. In hindsight I'd model it as a small
  fact `fact_fx_rate` and let the enricher join through it. Current
  shape works but it's the one bit of the model where the star
  metaphor breaks down.

## 5. Consumer-facing impact

The metric that mattered to the business wasn't latency or
throughput; it was *request turnaround*. Before the pipeline, a
cross-team data request — "give me yesterday's exposure to issuer X
across all UCITS funds" — took five days because someone had to
chase three custodians, reconcile by hand, and email a CSV. After
the schema landed and the three views above existed, the same
request was a Snowflake query someone wrote in the BI tool: same
day, often same hour.

Other knock-on effects:

- **One number, one source.** Disagreement between Risk and
  Compliance dropped sharply because both teams joined the same
  fact. When they disagreed, the disagreement was now about the
  *interpretation* (e.g. is FX-adjusted market value the right
  exposure measure?) — a much more productive argument.
- **Faster ops triage.** "FUND_0042 missing on 20260518" is a
  consumer-group seek away from a reason code.
- **Cheaper warehouse.** The per-team extracts had each been
  running their own full table scans. Centralising and clustering
  cut warehouse hours noticeably; I don't have the exact figure
  here, but it was the line item we showed in the year-end review.

## 6. What I'd do differently next time

1. **CDC from custodians where they support it.** Two of the five
   custodians offered change-data-capture endpoints by the end of
   the project. We never adopted them because daily snapshots fit
   the consumer pattern. But CDC would have made same-day intra-day
   refreshes trivial, which would have unlocked intra-day risk
   analytics. The current architecture doesn't preclude it — the
   producer is the only thing that changes — and I should have
   built that producer earlier.

2. **Schema registry, not just pydantic.** We enforced schemas in
   the Python workers via pydantic, which worked, but it meant a
   misbehaving producer could write garbage onto a topic that
   downstream consumers would then have to reject. A real schema
   registry (Avro or JSON Schema) would have failed the producer
   instead, closer to the source of the bug. Cheap to add in
   hindsight.

3. **Audit table for consumer reads, not just loads.** We had
   `ops.load_audit` but not a read-side audit. When Risk's overnight
   batch silently changed its query in a way that doubled warehouse
   spend, we found out from the bill. A simple query tagger plus a
   monthly review would have caught it.

## 7. How the repo maps to the writeup

| Section          | Files                                                      |
| ---------------- | ---------------------------------------------------------- |
| Topic layout     | `config/topics.yml`, `scripts/bootstrap_topics.sh`         |
| Producers        | `src/ingestion/custodian_file_producer.py`, `custodian_api_producer.py` |
| Validation + DLQ | `src/processing/validator.py`                              |
| Enrichment + FX  | `src/processing/enricher.py`                               |
| Snowflake load   | `src/loader/snowflake_sink.py`                             |
| Star schema      | `sql/02_dimensions.sql`, `sql/03_fact_holdings.sql`        |
| Consumer views   | `sql/04_views.sql`                                         |
| Synthetic data   | `scripts/generate_custodian_files.py`                      |
| Tests            | `tests/test_validation.py`                                 |

The data generator in `scripts/` produces a realistic-shaped day
(500 funds, ~2 M rows split across 5 custodians, 4 % of funds
deliberately appearing on two custodians so the recon view has
something to find). Running the end-to-end pipeline against that
synthetic day is the fastest way to see the design in motion.
