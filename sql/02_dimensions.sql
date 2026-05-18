-- Dimensions for the star schema.
--
-- Surrogate keys are sequence-backed integers so the fact table is
-- narrow. Natural keys are kept alongside for traceability back to
-- the custodian feed. SCD type 2 on fund + security because Risk
-- needs to reconstruct a historical position as it was, not as
-- the security master looks today.

USE SCHEMA IM_HOLDINGS.CORE;

-- ---------------------------------------------------------------- dim_date
CREATE TABLE IF NOT EXISTS dim_date (
    date_key            NUMBER(8,0)   PRIMARY KEY,         -- YYYYMMDD
    business_date       DATE          NOT NULL,
    iso_year            NUMBER(4,0)   NOT NULL,
    iso_week            NUMBER(2,0)   NOT NULL,
    month_num           NUMBER(2,0)   NOT NULL,
    quarter_num         NUMBER(1,0)   NOT NULL,
    is_month_end        BOOLEAN       NOT NULL,
    is_quarter_end      BOOLEAN       NOT NULL,
    is_year_end         BOOLEAN       NOT NULL,
    is_business_day     BOOLEAN       NOT NULL
);

-- ---------------------------------------------------------------- dim_custodian
CREATE TABLE IF NOT EXISTS dim_custodian (
    custodian_key       NUMBER        PRIMARY KEY AUTOINCREMENT,
    custodian_id        VARCHAR(16)   NOT NULL UNIQUE,      -- e.g. SSB, BNYM, JPMC
    custodian_name      VARCHAR(128)  NOT NULL,
    feed_type           VARCHAR(16)   NOT NULL,             -- FILE | API
    sla_cutoff_utc      TIME          NOT NULL,             -- when we expect the feed
    is_active           BOOLEAN       NOT NULL DEFAULT TRUE
);

-- ---------------------------------------------------------------- dim_fund (SCD2)
CREATE TABLE IF NOT EXISTS dim_fund (
    fund_key            NUMBER        PRIMARY KEY AUTOINCREMENT,
    fund_id             VARCHAR(16)   NOT NULL,             -- IM-internal
    fund_name           VARCHAR(256)  NOT NULL,
    base_ccy            CHAR(3)       NOT NULL,
    strategy            VARCHAR(64),                        -- e.g. Global Equity LS
    inception_date      DATE,
    valid_from          TIMESTAMP_NTZ NOT NULL,
    valid_to            TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
    is_current          BOOLEAN       NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_fund_version UNIQUE (fund_id, valid_from)
);

-- ---------------------------------------------------------------- dim_security (SCD2)
CREATE TABLE IF NOT EXISTS dim_security (
    security_key        NUMBER        PRIMARY KEY AUTOINCREMENT,
    isin                CHAR(12)      NOT NULL,
    cusip               CHAR(9),
    sedol               CHAR(7),
    ticker              VARCHAR(16),
    security_name       VARCHAR(256)  NOT NULL,
    asset_class         VARCHAR(32)   NOT NULL,             -- EQUITY|BOND|FX|DERIV|CASH
    issuer              VARCHAR(256),
    issue_ccy           CHAR(3)       NOT NULL,
    country_of_risk     CHAR(2),
    valid_from          TIMESTAMP_NTZ NOT NULL,
    valid_to            TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
    is_current          BOOLEAN       NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_security_version UNIQUE (isin, valid_from)
);
