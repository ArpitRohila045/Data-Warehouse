
CREATE TABLE IF NOT EXISTS raw_customers (
    customer_id     VARCHAR(50),
    name            VARCHAR(50),
    dob             VARCHAR(50),
    gender          VARCHAR(50),
    pan_number      VARCHAR(50),
    city            VARCHAR(50),
    state           VARCHAR(50),
    phone           VARCHAR(50),
    email           VARCHAR(50),
    kyc_status      VARCHAR(50),
    segment         VARCHAR(50),
    occupation      VARCHAR(50),
    annual_income   VARCHAR(50),
    created_at      VARCHAR(50),
    updated_at      VARCHAR(50),
    is_active       VARCHAR(50),
    _ingested_at    TIMESTAMP DEFAULT NOW(),
    _source_file    VARCHAR(50)
);


CREATE INDEX IF NOT EXISTS idx_customers_kyc    ON raw_customers(kyc_status);
CREATE INDEX IF NOT EXISTS idx_customers_segment ON raw_customers(segment);
CREATE INDEX IF NOT EXISTS idx_customers_state   ON raw_customers(state);