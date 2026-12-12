-- PostgreSQL OLAP Star Schema & Audit Layer for aml-graph-risk-pipeline

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id VARCHAR(64) PRIMARY KEY,
    full_name VARCHAR(255) NOT NULL,
    kyc_tier VARCHAR(32) NOT NULL CHECK (kyc_tier IN ('STANDARD', 'ENHANCED', 'PRIVATE_BANK', 'INSTITUTIONAL')),
    risk_rating VARCHAR(16) NOT NULL CHECK (risk_rating IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    country_code CHAR(2) NOT NULL,
    is_pep BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_account (
    account_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL REFERENCES dim_customer(customer_id),
    account_type VARCHAR(32) NOT NULL CHECK (account_type IN ('CHECKING', 'SAVINGS', 'CORPORATE', 'BROKERAGE', 'OFFSHORE')),
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    country_code CHAR(2) NOT NULL,
    status VARCHAR(24) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'FROZEN', 'UNDER_REVIEW', 'CLOSED')),
    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id VARCHAR(64) PRIMARY KEY,
    source_account_id VARCHAR(64) NOT NULL,
    target_account_id VARCHAR(64) NOT NULL,
    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
    currency CHAR(3) NOT NULL DEFAULT 'USD',
    channel VARCHAR(32) NOT NULL CHECK (channel IN ('WIRE', 'ACH', 'CASH_DEPOSIT', 'INTERNAL_TRANSFER', 'SWIFT')),
    country_code CHAR(2) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS fact_aml_alerts (
    alert_id VARCHAR(64) PRIMARY KEY,
    account_id VARCHAR(64) NOT NULL,
    rule_id VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    risk_score NUMERIC(5, 2) NOT NULL CHECK (risk_score >= 0 AND risk_score <= 100),
    total_amount NUMERIC(18, 2) NOT NULL CHECK (total_amount >= 0),
    tx_count INTEGER NOT NULL CHECK (tx_count >= 1),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::JSONB,
    status VARCHAR(24) NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'INVESTIGATING', 'SAR_FILED', 'DISMISSED')),
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw_transactions_audit (
    audit_id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(64) NOT NULL,
    kafka_topic VARCHAR(128) NOT NULL,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS batch_reconciliation_log (
    run_id VARCHAR(64) PRIMARY KEY,
    batch_date DATE NOT NULL,
    streaming_tx_count BIGINT NOT NULL,
    batch_tx_count BIGINT NOT NULL,
    discrepancy_count BIGINT NOT NULL,
    streaming_total_amount NUMERIC(18, 2) NOT NULL,
    batch_total_amount NUMERIC(18, 2) NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('RECONCILED', 'DISCREPANCY', 'FAILED')),
    executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_account_customer
    ON dim_account (customer_id);

CREATE INDEX IF NOT EXISTS idx_fact_tx_source_ts
    ON fact_transactions (source_account_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_fact_tx_target_ts
    ON fact_transactions (target_account_id, event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_fact_tx_event_ts
    ON fact_transactions (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_fact_alerts_account_ts
    ON fact_aml_alerts (account_id, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_fact_alerts_rule_severity
    ON fact_aml_alerts (rule_id, severity);

CREATE INDEX IF NOT EXISTS idx_raw_audit_tx_id
    ON raw_transactions_audit (transaction_id);

CREATE OR REPLACE VIEW vw_aml_alert_summary AS
SELECT
    a.alert_id,
    a.account_id,
    da.customer_id,
    dc.full_name AS customer_name,
    dc.risk_rating AS customer_risk_rating,
    dc.is_pep,
    da.account_type,
    da.country_code AS account_country,
    a.rule_id,
    a.severity,
    a.risk_score,
    a.total_amount,
    a.tx_count,
    a.window_start,
    a.window_end,
    a.status AS alert_status,
    a.detected_at
FROM fact_aml_alerts a
LEFT JOIN dim_account da ON a.account_id = da.account_id
LEFT JOIN dim_customer dc ON da.customer_id = dc.customer_id;

INSERT INTO dim_customer (customer_id, full_name, kyc_tier, risk_rating, country_code, is_pep)
VALUES
    ('CUST-1001', 'Northbridge Capital Holdings LLC', 'INSTITUTIONAL', 'HIGH', 'US', FALSE),
    ('CUST-1002', 'Elena Rostova', 'PRIVATE_BANK', 'HIGH', 'CY', TRUE),
    ('CUST-1003', 'Apex Maritime Logistics Ltd', 'ENHANCED', 'MEDIUM', 'PA', FALSE),
    ('CUST-1004', 'Marcus Vance', 'STANDARD', 'LOW', 'US', FALSE),
    ('CUST-1005', 'Kestrel Trade Partners SA', 'ENHANCED', 'CRITICAL', 'VG', FALSE),
    ('CUST-1006', 'Priya Nair', 'ENHANCED', 'LOW', 'GB', FALSE),
    ('CUST-1007', 'Vanguard Meridian Corp', 'INSTITUTIONAL', 'MEDIUM', 'CH', FALSE),
    ('CUST-1008', 'Lucas Meyer', 'STANDARD', 'LOW', 'DE', FALSE)
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO dim_account (account_id, customer_id, account_type, currency, country_code, status)
VALUES
    ('ACC-1001', 'CUST-1001', 'CORPORATE', 'USD', 'US', 'ACTIVE'),
    ('ACC-1002', 'CUST-1002', 'OFFSHORE', 'USD', 'CY', 'ACTIVE'),
    ('ACC-1003', 'CUST-1003', 'CORPORATE', 'USD', 'PA', 'ACTIVE'),
    ('ACC-1004', 'CUST-1004', 'CHECKING', 'USD', 'US', 'ACTIVE'),
    ('ACC-1005', 'CUST-1005', 'OFFSHORE', 'USD', 'VG', 'UNDER_REVIEW'),
    ('ACC-1006', 'CUST-1006', 'BROKERAGE', 'USD', 'GB', 'ACTIVE'),
    ('ACC-1007', 'CUST-1007', 'CORPORATE', 'USD', 'CH', 'ACTIVE'),
    ('ACC-1008', 'CUST-1008', 'SAVINGS', 'USD', 'DE', 'ACTIVE'),
    ('ACC-1009', 'CUST-1005', 'OFFSHORE', 'USD', 'KY', 'ACTIVE'),
    ('ACC-1010', 'CUST-1001', 'BROKERAGE', 'USD', 'US', 'ACTIVE')
ON CONFLICT (account_id) DO NOTHING;
