-- Fact table + supporting ops tables.
--
-- Clustered on (date_key, fund_key) because every consumer query
-- starts "for this fund on this date". That keeps Risk's overnight
-- VaR pull and Compliance's mandate checks both pruning to a single
-- micro-partition cluster, instead of scanning a year of holdings.

USE SCHEMA IM_HOLDINGS.CORE;

CREATE TABLE IF NOT EXISTS fact_holdings (
    holding_id          VARCHAR(64)   NOT NULL,             -- hash(fund+custodian+security+date+lot)
    date_key            NUMBER(8,0)   NOT NULL,
    fund_key            NUMBER        NOT NULL,
    custodian_key       NUMBER        NOT NULL,
    security_key        NUMBER        NOT NULL,

    quantity            NUMBER(28,8)  NOT NULL,
    market_value_local  NUMBER(28,4)  NOT NULL,
    market_value_base   NUMBER(28,4)  NOT NULL,             -- in fund base ccy
    cost_basis_local    NUMBER(28,4),
    unrealised_pnl_base NUMBER(28,4),
    fx_rate_to_base     NUMBER(18,8)  NOT NULL,
    price_local         NUMBER(28,8)  NOT NULL,
    price_source        VARCHAR(32)   NOT NULL,             -- e.g. BBG, RIC, CUST
    accrual_local       NUMBER(28,4)  DEFAULT 0,

    -- lineage / audit
    custodian_lot_id    VARCHAR(64),
    source_file         VARCHAR(256),
    kafka_offset        NUMBER,
    loaded_at           TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),

    CONSTRAINT pk_fact_holdings PRIMARY KEY (holding_id),
    CONSTRAINT fk_date          FOREIGN KEY (date_key)      REFERENCES dim_date(date_key),
    CONSTRAINT fk_fund          FOREIGN KEY (fund_key)      REFERENCES dim_fund(fund_key),
    CONSTRAINT fk_custodian     FOREIGN KEY (custodian_key) REFERENCES dim_custodian(custodian_key),
    CONSTRAINT fk_security      FOREIGN KEY (security_key)  REFERENCES dim_security(security_key)
)
CLUSTER BY (date_key, fund_key);

-- ---------------------------------------------------------------- staging
USE SCHEMA IM_HOLDINGS.STAGING;

-- Loader appends here, then MERGEs into CORE.fact_holdings. Keeping a
-- staging table is what lets us re-run a day idempotently: truncate
-- staging for that date_key, replay Kafka, MERGE.
CREATE TABLE IF NOT EXISTS fact_holdings_stg LIKE IM_HOLDINGS.CORE.fact_holdings;

-- ---------------------------------------------------------------- ops
USE SCHEMA IM_HOLDINGS.OPS;

CREATE TABLE IF NOT EXISTS load_audit (
    load_id             VARCHAR(36)   PRIMARY KEY,          -- uuid
    business_date       DATE          NOT NULL,
    custodian_id        VARCHAR(16)   NOT NULL,
    rows_received       NUMBER,
    rows_validated      NUMBER,
    rows_rejected       NUMBER,
    rows_loaded         NUMBER,
    started_at          TIMESTAMP_LTZ NOT NULL,
    finished_at         TIMESTAMP_LTZ,
    status              VARCHAR(16)   NOT NULL              -- RUNNING|OK|FAILED
);

CREATE TABLE IF NOT EXISTS rejections (
    rejection_id        NUMBER        PRIMARY KEY AUTOINCREMENT,
    load_id             VARCHAR(36)   NOT NULL,
    business_date       DATE          NOT NULL,
    fund_id             VARCHAR(16),
    custodian_id        VARCHAR(16),
    isin                CHAR(12),
    reason_code         VARCHAR(64)   NOT NULL,             -- e.g. UNKNOWN_ISIN, NEGATIVE_QTY
    reason_detail       VARCHAR(1024),
    raw_payload         VARIANT,
    rejected_at         TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
);
