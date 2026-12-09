USE bigdata;

CREATE TABLE IF NOT EXISTS report_product_sales (
    product_key   Int64,
    product_name  String,
    category      String,
    brand         String,
    units_sold    Int64,
    revenue       Decimal(18, 2),
    rating        Float64,
    reviews       Int32,
    units_rank    Int32
) ENGINE = MergeTree ORDER BY product_key;

CREATE TABLE IF NOT EXISTS report_customer_sales (
    customer_key   Int64,
    customer_name  String,
    country        String,
    total_spent    Decimal(18, 2),
    orders         Int64,
    avg_check      Decimal(18, 2),
    spent_rank     Int32
) ENGINE = MergeTree ORDER BY customer_key;

CREATE TABLE IF NOT EXISTS report_sales_time (
    year                  Int32,
    month                 Int32,
    revenue               Decimal(18, 2),
    units_sold            Int64,
    orders                Int64,
    avg_order_value       Decimal(18, 2),
    avg_order_quantity    Float64,
    prev_month_revenue    Nullable(Decimal(18, 2)),
    revenue_change_pct    Nullable(Float64)
) ENGINE = MergeTree ORDER BY (year, month);

CREATE TABLE IF NOT EXISTS report_store_sales (
    store_key     Int64,
    store_name    String,
    city          String,
    state         Nullable(String),
    country       String,
    revenue       Decimal(18, 2),
    orders        Int64,
    avg_check     Decimal(18, 2),
    revenue_rank  Int32
) ENGINE = MergeTree ORDER BY store_key;

CREATE TABLE IF NOT EXISTS report_supplier_sales (
    supplier_key       Int64,
    supplier_name      String,
    country            String,
    revenue            Decimal(18, 2),
    orders             Int64,
    avg_product_price  Decimal(18, 2),
    revenue_rank       Int32
) ENGINE = MergeTree ORDER BY supplier_key;

CREATE TABLE IF NOT EXISTS report_product_quality (
    product_key         Int64,
    product_name        String,
    category            String,
    rating              Float64,
    reviews             Int32,
    units_sold          Int64,
    rating_rank_desc    Int32,
    rating_rank_asc     Int32,
    reviews_rank        Int32,
    rating_sales_corr   Nullable(Float64)
) ENGINE = MergeTree ORDER BY product_key;
