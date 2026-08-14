-- sql/01_schema.sql
-- Warehouse DDL. Idempotent: safe to run at the start of every batch.

CREATE SEQUENCE IF NOT EXISTS seq_exception_id START 1;
CREATE SEQUENCE IF NOT EXISTS seq_recon_id START 1;

-- ---------------------------------------------------------------------------
-- Curated fact table. Only records that cleared every quarantine rule.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    record_uid      VARCHAR UNIQUE NOT NULL,   -- row-level lineage key
    tx_id           VARCHAR PRIMARY KEY,       -- on-chain hash (surrogate if null at source)
    tx_ts           TIMESTAMPTZ    NOT NULL,
    tx_date         DATE           NOT NULL,
    from_wallet     VARCHAR        NOT NULL,
    to_wallet       VARCHAR        NOT NULL,
    amount_satoshi  BIGINT         NOT NULL,
    price_usd       DECIMAL(18,2)  NOT NULL,
    amount_usd      DECIMAL(20,2)  NOT NULL,
    chain           VARCHAR,
    source_system   VARCHAR,
    batch_id        VARCHAR        NOT NULL,
    source_file     VARCHAR,
    ingested_at     TIMESTAMPTZ    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tx_from  ON transactions (from_wallet);
CREATE INDEX IF NOT EXISTS idx_tx_to    ON transactions (to_wallet);
CREATE INDEX IF NOT EXISTS idx_tx_ts    ON transactions (tx_ts);
CREATE INDEX IF NOT EXISTS idx_tx_batch ON transactions (batch_id);

-- ---------------------------------------------------------------------------
-- Quarantine table. Every rejected or flagged record with a replayable payload.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_exceptions (
    exception_id    BIGINT PRIMARY KEY DEFAULT nextval('seq_exception_id'),
    batch_id        VARCHAR,
    record_uid      VARCHAR,
    tx_id           VARCHAR,
    wallet_address  VARCHAR,
    rule_code       VARCHAR      NOT NULL,
    severity        VARCHAR      NOT NULL,
    field_name      VARCHAR,
    field_value     VARCHAR,
    amount_usd      DECIMAL(20,2),
    is_quarantined  BOOLEAN      NOT NULL DEFAULT TRUE,
    payload_json    VARCHAR,
    detected_at     TIMESTAMPTZ  NOT NULL,
    resolved_at     TIMESTAMPTZ,
    resolution_note VARCHAR
);

CREATE INDEX IF NOT EXISTS idx_exc_batch ON audit_exceptions (batch_id);
CREATE INDEX IF NOT EXISTS idx_exc_rule  ON audit_exceptions (rule_code);

-- ---------------------------------------------------------------------------
-- Sanctions reference (OFAC SDN, UN consolidated, EU FSF).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sanctioned_wallets (
    wallet_address  VARCHAR PRIMARY KEY,
    list_name       VARCHAR NOT NULL,
    program         VARCHAR,
    entity_name     VARCHAR,
    listed_on       DATE,
    risk_weight     INTEGER DEFAULT 100,
    is_active       BOOLEAN DEFAULT TRUE,
    loaded_at       TIMESTAMPTZ DEFAULT now()
);

-- Optional attribution overlay: exchanges, mixers, bridges, custodians.
CREATE TABLE IF NOT EXISTS wallet_labels (
    wallet_address  VARCHAR PRIMARY KEY,
    label           VARCHAR,
    category        VARCHAR,
    is_exchange     BOOLEAN DEFAULT FALSE,
    is_mixer        BOOLEAN DEFAULT FALSE
);

-- ---------------------------------------------------------------------------
-- Control tables.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_batch (
    batch_id          VARCHAR PRIMARY KEY,
    source_file       VARCHAR       NOT NULL,
    source_row_count  BIGINT        NOT NULL,
    source_sum_usd    DECIMAL(20,2) NOT NULL,
    started_at        TIMESTAMPTZ   NOT NULL,
    completed_at      TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit_reconciliation (
    recon_id               BIGINT PRIMARY KEY DEFAULT nextval('seq_recon_id'),
    batch_id               VARCHAR NOT NULL,
    source_row_count       BIGINT,
    target_row_count       BIGINT,
    quarantined_row_count  BIGINT,
    source_sum_usd         DECIMAL(20,2),
    target_sum_usd         DECIMAL(20,2),
    quarantined_sum_usd    DECIMAL(20,2),
    variance_rows          BIGINT,
    variance_usd           DECIMAL(20,2),
    exception_rate_pct     DECIMAL(6,2),
    status                 VARCHAR NOT NULL,
    failure_reason         VARCHAR,
    checked_at             TIMESTAMPTZ NOT NULL
);

-- ---------------------------------------------------------------------------
-- Tunable detection thresholds and scoring weights (no code change to retune).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_threshold (
    threshold_key VARCHAR PRIMARY KEY,
    threshold_val DOUBLE  NOT NULL,
    description   VARCHAR
);

INSERT INTO ref_threshold (threshold_key, threshold_val, description) VALUES
    ('STRUCTURING_BAND_LOW',      9000,  'Lower bound of the sub-threshold band, USD'),
    ('STRUCTURING_BAND_HIGH',     9999,  'Upper bound of the sub-threshold band, USD'),
    ('STRUCTURING_MIN_TX',        3,     'Minimum legs in the rolling 24h window'),
    ('STRUCTURING_WINDOW_HOURS',  24,    'Rolling window length, hours'),
    ('PASSTHROUGH_MAX_MINUTES',   15,    'Maximum dwell between inbound and outbound'),
    ('PASSTHROUGH_MIN_RATIO',     0.90,  'Minimum share of inbound value forwarded'),
    ('VELOCITY_TX_PER_DAY',       50,    'Population baseline for transaction velocity')
ON CONFLICT (threshold_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS ref_risk_weight (
    rule_code   VARCHAR PRIMARY KEY,
    weight      INTEGER NOT NULL,
    description VARCHAR
);

INSERT INTO ref_risk_weight (rule_code, weight, description) VALUES
    ('SANCTIONS',    45, 'Direct counterparty on an active sanctions list'),
    ('STRUCTURING',  25, 'Rule A: 3+ transfers of $9,000-$9,999 within 24h'),
    ('PASS_THROUGH', 20, 'Rule B: >90% of inbound value forwarded within 15 minutes'),
    ('VELOCITY',      5, 'Transaction frequency above the population baseline'),
    ('DATA_QUALITY',  5, 'Open quarantine findings attached to the wallet')
ON CONFLICT (rule_code) DO NOTHING;
