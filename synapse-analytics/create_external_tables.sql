-- Synapse Analytics Serverless SQL Pool — External table definitions over ADLS Gen2
-- Uses Delta Lake reader (PolyBase) to query Gold layer tables directly

-- External data source pointing to ADLS Gen2 Gold container
CREATE EXTERNAL DATA SOURCE [GoldLayer]
WITH (
    LOCATION = 'https://youraccount.dfs.core.windows.net/gold',
    CREDENTIAL = [AzureStorageSAS]
);
GO

-- External file format for Delta Lake
CREATE EXTERNAL FILE FORMAT [DeltaLakeFormat]
WITH (FORMAT_TYPE = DELTA);
GO

-- ── FACT TABLES ──────────────────────────────────────────────────────────────

CREATE EXTERNAL TABLE [gold].[fct_daily_sales_summary]
(
    order_date          DATE,
    store_code          NVARCHAR(20),
    region              NVARCHAR(100),
    country             NVARCHAR(100),
    product_sku         NVARCHAR(50),
    category            NVARCHAR(100),
    brand               NVARCHAR(100),
    order_count         INT,
    unique_customers    INT,
    total_units_sold    INT,
    gross_revenue       DECIMAL(18,2),
    total_cost          DECIMAL(18,2),
    gross_margin        DECIMAL(10,2),
    avg_days_to_ship    DECIMAL(5,1),
    max_order_value     DECIMAL(18,2),
    min_order_value     DECIMAL(18,2),
    year                INT,
    month               INT,
    quarter             INT,
    day_of_week         INT,
    _gold_updated_at    DATETIME2
)
WITH (
    DATA_SOURCE = [GoldLayer],
    LOCATION = '/fct_daily_sales_summary',
    FILE_FORMAT = [DeltaLakeFormat]
);
GO

CREATE EXTERNAL TABLE [gold].[dim_customer]
(
    customer_key            NVARCHAR(64),
    customer_id             NVARCHAR(50),
    full_name               NVARCHAR(200),
    email                   NVARCHAR(200),
    phone                   NVARCHAR(50),
    city                    NVARCHAR(100),
    state                   NVARCHAR(100),
    country                 NVARCHAR(100),
    customer_segment        NVARCHAR(50),
    effective_start_date    DATE,
    effective_end_date      DATE,
    is_current              BIT,
    _updated_at             DATETIME2
)
WITH (
    DATA_SOURCE = [GoldLayer],
    LOCATION = '/dim_customer',
    FILE_FORMAT = [DeltaLakeFormat]
);
GO

-- ── REPORTING VIEWS ───────────────────────────────────────────────────────────

CREATE OR ALTER VIEW [reporting].[vw_monthly_revenue_by_region]
AS
SELECT
    DATEFROMPARTS(s.year, s.month, 1)  AS month_start,
    s.region,
    s.country,
    s.category,
    SUM(s.gross_revenue)               AS total_revenue,
    SUM(s.total_cost)                  AS total_cost,
    SUM(s.gross_revenue - s.total_cost) AS gross_profit,
    AVG(s.gross_margin)                AS avg_gross_margin_pct,
    SUM(s.order_count)                 AS total_orders,
    SUM(s.unique_customers)            AS total_customers,
    SUM(s.total_units_sold)            AS total_units
FROM gold.fct_daily_sales_summary AS s
GROUP BY s.year, s.month, s.region, s.country, s.category;
GO

CREATE OR ALTER VIEW [reporting].[vw_top_products_ytd]
AS
SELECT
    s.product_sku,
    s.category,
    s.brand,
    SUM(s.gross_revenue)      AS ytd_revenue,
    SUM(s.total_units_sold)   AS ytd_units,
    AVG(s.gross_margin)       AS avg_margin_pct,
    RANK() OVER (
        PARTITION BY s.category
        ORDER BY SUM(s.gross_revenue) DESC
    )                         AS rank_in_category
FROM gold.fct_daily_sales_summary AS s
WHERE s.year = YEAR(GETDATE())
GROUP BY s.product_sku, s.category, s.brand;
GO
