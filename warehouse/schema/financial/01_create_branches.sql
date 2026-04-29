
CREATE TABLE IF NOT EXISTS row_branches (
    branch_id VARCHAR(50),
    branch_name VARCHAR(50),
    city VARCHAR(50),
    state VARCHAR(50),
    region VARCHAR(50),
    ifsc_code VARCHAR(50),
    pin_code VARCHAR(50),
    manager_id VARCHAR(50),
    is_active VARCHAR(50),
    opened_data VARCHAR(50),
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _source_file VARCHAR(50)
);

-- Index for region and state level aggregation queries
CREATE INDEX IF NOT EXISTS idx_branches_state ON raw_branches(state);
CREATE INDEX IF NOT EXISTS idx_branches_region ON raw_branches(region);
