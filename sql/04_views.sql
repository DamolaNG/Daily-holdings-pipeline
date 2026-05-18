-- Consumption views. Risk / Compliance / BI all sit on top of these,
-- so the star schema can evolve underneath without breaking their
-- queries.

USE SCHEMA IM_HOLDINGS.CORE;

CREATE OR REPLACE VIEW v_holdings_current AS
SELECT
    d.business_date,
    f.fund_id,
    f.fund_name,
    f.base_ccy,
    c.custodian_id,
    s.isin,
    s.ticker,
    s.asset_class,
    s.country_of_risk,
    h.quantity,
    h.market_value_local,
    h.market_value_base,
    h.unrealised_pnl_base,
    h.price_local,
    h.fx_rate_to_base,
    h.loaded_at
FROM fact_holdings h
JOIN dim_date      d ON d.date_key      = h.date_key
JOIN dim_fund      f ON f.fund_key      = h.fund_key      AND f.is_current
JOIN dim_custodian c ON c.custodian_key = h.custodian_key
JOIN dim_security  s ON s.security_key  = h.security_key  AND s.is_current;

-- Daily fund-level exposure summary; the BI tile that replaced the
-- five-day request turnaround.
CREATE OR REPLACE VIEW v_fund_exposure_daily AS
SELECT
    d.business_date,
    f.fund_id,
    f.fund_name,
    f.base_ccy,
    s.asset_class,
    s.country_of_risk,
    SUM(h.market_value_base)  AS exposure_base,
    COUNT(DISTINCT s.isin)    AS instrument_count
FROM fact_holdings h
JOIN dim_date     d ON d.date_key     = h.date_key
JOIN dim_fund     f ON f.fund_key     = h.fund_key     AND f.is_current
JOIN dim_security s ON s.security_key = h.security_key AND s.is_current
GROUP BY 1,2,3,4,5,6;

-- Reconciliation view: same fund seen by >1 custodian. This is the
-- one Compliance opens first when something looks off.
CREATE OR REPLACE VIEW v_holdings_recon AS
SELECT
    d.business_date,
    f.fund_id,
    s.isin,
    COUNT(DISTINCT c.custodian_id)            AS custodian_count,
    SUM(h.quantity)                            AS total_quantity,
    SUM(h.market_value_base)                   AS total_mv_base,
    MAX(h.market_value_base) - MIN(h.market_value_base) AS mv_spread_base
FROM fact_holdings h
JOIN dim_date      d ON d.date_key      = h.date_key
JOIN dim_fund      f ON f.fund_key      = h.fund_key      AND f.is_current
JOIN dim_custodian c ON c.custodian_key = h.custodian_key
JOIN dim_security  s ON s.security_key  = h.security_key  AND s.is_current
GROUP BY 1,2,3
HAVING COUNT(DISTINCT c.custodian_id) > 1;
