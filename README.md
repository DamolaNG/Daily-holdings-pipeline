# Daily Holdings Pipeline (simulated)

A reduced-scale recreation of the daily holdings pipeline I designed at
IM Global Partner. Custodian files and APIs land in Kafka, get validated
and enriched, then loaded into Snowflake under a star schema that Risk,
Compliance and BI all consume.

Scale modelled:

- ~2 M holdings/day
- 500 funds
- 5 custodians (3 file drops, 2 REST APIs)

The design walkthrough lives in [`study.md`](./study.md) — read that first
if you want the *why*. This README is just the *how to run it*.

## Stack

| Layer       | Tool                                           |
| ----------- | ---------------------------------------------- |
| Transport   | Apache Kafka (local via docker-compose)        |
| Schemas     | Pydantic, JSON on the wire                     |
| Workers     | Python 3.11 (`confluent-kafka`)                |
| Warehouse   | Snowflake (star schema)                        |
| Orchestrate | `scripts/run_pipeline.sh`                      |

## Layout

```
.
├── study.md                 design walkthrough
├── docker-compose.yml       local Kafka + Schema Registry
├── config/topics.yml        topic + partition layout
├── sql/                     Snowflake DDL (dims + fact + views)
├── src/
│   ├── ingestion/           file + API producers
│   ├── processing/          validator, enricher
│   ├── loader/              Snowflake sink
│   └── common/              shared schemas + clients
├── scripts/                 generators, bootstrap, runners
└── tests/                   schema + validation tests
```

## Quick start

```bash
# 1. Bring up Kafka
docker compose up -d

# 2. Create topics with the partition layout from config/topics.yml
./scripts/bootstrap_topics.sh

# 3. Generate one business day of synthetic custodian files (2 M rows)
python scripts/generate_custodian_files.py --business-date 2026-05-18

# 4. Run the pipeline end-to-end
./scripts/run_pipeline.sh 2026-05-18
```

The Snowflake sink expects credentials in `.env` (copy `.env.example`).
