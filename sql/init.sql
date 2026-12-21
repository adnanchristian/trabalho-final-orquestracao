-- =============================================================================
-- Medallion Analytics — schemas Bronze / Silver / Gold (idempotente)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ---------------------------------------------------------------------------
-- BRONZE — dados brutos (payload JSON + metadados de ingestão)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.products_raw (
    ingest_id       BIGSERIAL PRIMARY KEY,
    source_system   TEXT           NOT NULL,
    source_mode     TEXT           NOT NULL,  -- api | seed
    payload         JSONB          NOT NULL,
    ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    execution_date  DATE           NOT NULL,
    CONSTRAINT uq_bronze_products_raw UNIQUE (execution_date, source_system)
);

CREATE TABLE IF NOT EXISTS bronze.carts_raw (
    ingest_id       BIGSERIAL PRIMARY KEY,
    source_system   TEXT           NOT NULL,
    source_mode     TEXT           NOT NULL,
    payload         JSONB          NOT NULL,
    ingested_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    execution_date  DATE           NOT NULL,
    CONSTRAINT uq_bronze_carts_raw UNIQUE (execution_date, source_system)
);

-- ---------------------------------------------------------------------------
-- SILVER — dados limpos / tipados / normalizados
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.products (
    product_id      INTEGER        NOT NULL,
    title           TEXT           NOT NULL,
    price           NUMERIC(12, 2) NOT NULL,
    description     TEXT,
    category        TEXT           NOT NULL,
    image_url       TEXT,
    rating_rate     NUMERIC(4, 2),
    rating_count    INTEGER,
    execution_date  DATE           NOT NULL,
    loaded_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_silver_products PRIMARY KEY (product_id, execution_date)
);

CREATE TABLE IF NOT EXISTS silver.cart_items (
    cart_id         INTEGER        NOT NULL,
    user_id         INTEGER        NOT NULL,
    product_id      INTEGER        NOT NULL,
    quantity        INTEGER        NOT NULL CHECK (quantity > 0),
    cart_date       DATE,
    execution_date  DATE           NOT NULL,
    loaded_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_silver_cart_items PRIMARY KEY (cart_id, product_id, execution_date)
);

CREATE INDEX IF NOT EXISTS idx_silver_products_category
    ON silver.products (category);

CREATE INDEX IF NOT EXISTS idx_silver_cart_items_product
    ON silver.cart_items (product_id);

-- ---------------------------------------------------------------------------
-- GOLD — métricas de negócio (UPSERT idempotente por execution_date)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.category_metrics (
    category            TEXT           NOT NULL,
    product_count       INTEGER        NOT NULL,
    avg_price           NUMERIC(12, 2) NOT NULL,
    min_price           NUMERIC(12, 2) NOT NULL,
    max_price           NUMERIC(12, 2) NOT NULL,
    total_catalog_value NUMERIC(14, 2) NOT NULL,
    units_sold          INTEGER        NOT NULL DEFAULT 0,
    estimated_revenue   NUMERIC(14, 2) NOT NULL DEFAULT 0,
    execution_date      DATE           NOT NULL,
    loaded_at           TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_gold_category_metrics UNIQUE (category, execution_date)
);

CREATE TABLE IF NOT EXISTS gold.daily_kpis (
    execution_date      DATE           NOT NULL PRIMARY KEY,
    total_products      INTEGER        NOT NULL,
    total_categories    INTEGER        NOT NULL,
    total_carts         INTEGER        NOT NULL,
    total_units_sold    INTEGER        NOT NULL,
    estimated_revenue   NUMERIC(14, 2) NOT NULL,
    avg_ticket_estimate NUMERIC(12, 2) NOT NULL,
    source_mode         TEXT           NOT NULL,
    loaded_at           TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_category_metrics_exec
    ON gold.category_metrics (execution_date);
