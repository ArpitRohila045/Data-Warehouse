
CREATE TABLE IF NOT EXISTS raw_accounts(
    account_id      VARCHAR(50),
    customer_id     VARCHAR(50),
    branch_id       VARCHAR(50),
    account_number  VARCHAR(50),
    account_type    VARCHAR(50),
    balance         VARCHAR(50),
    min_balance     VARCHAR(50),
    open_data       VARCHAR(50),
    close_date      VARCHAR(50),
    status          VARCHAR(50),
    currency        VARCHAR(50),
    interest_rate   VARCHAR(50),
    _ingested_at    TIMESTAMP DEFAULT NOW(),
    _source_file    VARCHAR(50)
);

CREATE INDEX IF NOT EXISTS idx_accounts_customer ON raw_accounts(customer_id);
CREATE INDEX IF NOT EXISTS idx_accounts_branch   ON raw_accounts(branch_id);
CREATE INDEX IF NOT EXISTS idx_accounts_type     ON raw_accounts(account_type);
CREATE INDEX IF NOT EXISTS idx_accounts_status   ON raw_accounts(status);
