
CREATE SCHEMA IF NOT EXISTS gold;

-- ─────────────────────────────────────────────────────────────────────────────
-- dim_date
-- Generated date spine. Always load this first — fact_sales has a FK to it.
-- date_key is an INT in YYYYMMDD format (e.g. 20101229) so it matches the
-- raw INT dates that came from crm_sales_details before they were cast.
-- ─────────────────────────────────────────────────────────────────────────────

DROP TABLE IF EXISTS gold.dim_date CASCADE;

CREATE TABLE gold.dim_date (
    date_key        INT             PRIMARY KEY,    -- YYYYMMDD e.g. 20101229
    full_date       DATE            NOT NULL UNIQUE,
    year            SMALLINT        NOT NULL,
    month           SMALLINT        NOT NULL,       -- 1–12
    month_name      VARCHAR(12)     NOT NULL,       -- 'January'
    quarter         SMALLINT        NOT NULL,       -- 1–4
    week_of_year    SMALLINT        NOT NULL,
    day_of_month    SMALLINT        NOT NULL,
    day_name        VARCHAR(12)     NOT NULL,       -- 'Monday'
    is_weekday      BOOLEAN         NOT NULL,
    is_month_start  BOOLEAN         NOT NULL,
    is_month_end    BOOLEAN         NOT NULL,
    _loaded_at      TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_dim_date_year      ON gold.dim_date(year);
CREATE INDEX idx_dim_date_month     ON gold.dim_date(year, month);
CREATE INDEX idx_dim_date_quater    ON gold.dim_date(year, quarter);


-- ─────────────────────────────────────────────────────────────────────────────
-- dim_customers
-- Merged from 3 Silver tables. customer_key is a surrogate (system-generated)
-- integer key. customer_id is the natural/business key from CRM.
-- Surrogate keys insulate the warehouse from upstream ID changes.
-- ─────────────────────────────────────────────────────────────────────────────
DROP TABLE IF EXISTS gold.dim_customers CASCADE;

CREATE TABLE gold.dim_customers (
    customer_key        SERIAL          PRIMARY KEY,    -- surrogate key
    customer_id         INT             NOT NULL UNIQUE, -- natural key from CRM
    customer_number     VARCHAR(50),
    first_name          VARCHAR(50),
    last_name           VARCHAR(50),
    age                 SMALLINT,
    country             VARCHAR(50),    -- from erp_loc_a101, canonicalised
    marital_status      VARCHAR(20),    -- 'Married' | 'Single' | 'Unknown'
    gender              VARCHAR(20),    -- 'Male' | 'Female' | 'Unknown'
    birthdate           DATE,
    create_date         DATE,
    _loaded_at          TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_dim_customers_id      ON gold.dim_customers(customer_id);
CREATE INDEX idx_dim_customers_country ON gold.dim_customers(country);
CREATE INDEX idx_dim_customers_gender  ON gold.dim_customers(gender);


-- ─────────────────────────────────────────────────────────────────────────────
-- dim_products
-- Merged from crm_prd_info + erp_px_cat_g1v2.
-- Only active products (prd_end_dt IS NULL) go into this dimension.
-- Historical/expired products would go into a slowly-changing dimension (SCD2)
-- which is a Phase 5+ enhancement.
-- ─────────────────────────────────────────────────────────────────────────────

DROP TABLE IF EXISTS gold.dim_products CASCADE;

CREATE TABLE gold.dim_products (
    product_key         SERIAL          PRIMARY KEY,     -- surrogate key
    product_id          INT             NOT NULL UNIQUE, -- natural key from CRM
    product_number      VARCHAR(50),    -- raw prd_key e.g. 'BK-R93R-62'
    product_name        VARCHAR(100),
    category_id         VARCHAR(50),    -- from erp_px_cat_g1v2
    category            VARCHAR(50),
    subcategory         VARCHAR(50),
    maintenence         VARCHAR(50),    -- 'Yes' | 'No' | 'Unknown'
    unit_cost           INT,            
    product_line        VARCHAR(50),    -- 'Mountain' | 'Road' | 'Touring' | 'Other Sale'
    start_date          DATE,
    _loaded_at          TIMESTAMP       DEFAULT NOW()
);

CREATE INDEX idx_dim_products_id      ON gold.dim_products(product_id);
CREATE INDEX idx_dim_products_cat     ON gold.dim_products(category);
CREATE INDEX idx_dim_products_subcat  ON gold.dim_products(subcategory);
CREATE INDEX idx_dim_products_line    ON gold.dim_products(product_line);


-- ─────────────────────────────────────────────────────────────────────────────
-- fact_sales
-- One row per sales line item. The grain is: one order line = one row.
-- All FKs are surrogate keys pointing to dimensions — never natural keys.
-- This is the core DWH best practice: facts reference dimensions via
-- surrogate keys so dimension changes don't break historical fact data.
-- ─────────────────────────────────────────────────────────────────────────────
DROP TABLE IF EXISTS gold.fact_sales CASCADE;

CREATE TABLE gold.fact_sales (
    sale_key            BIGSERIAL       PRIMARY KEY,    -- surrogate row key
    order_number        VARCHAR(50)     NOT NULL,
    product_key         INT,    -- surrogate row key
    customer_key        INT,    -- surrogate row key
    order_date          INT,
    ship_date           INT,
    due_date            INT,

    amount              FLOAT            NOT NULL,
    quantity            INT              NOT NULL,
    price               FLOAT, 
    _loaded_at          TIMESTAMP        DEFAULT NOW()
);

CREATE INDEX idx_fact_sales_order    ON gold.fact_sales(order_number);
CREATE INDEX idx_fact_sales_customer ON gold.fact_sales(customer_key);
CREATE INDEX idx_fact_sales_product  ON gold.fact_sales(product_key);
CREATE INDEX idx_fact_sales_date     ON gold.fact_sales(order_date);