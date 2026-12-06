from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import read_postgres

MONEY = "decimal(18,2)"


def rank(order_by: list, name: str):
    return F.row_number().over(Window.orderBy(*order_by)).cast("int").alias(name)


def product_sales(fact: DataFrame, product: DataFrame) -> DataFrame:
    sold = fact.groupBy("product_key").agg(
        F.sum("quantity").alias("units_sold"),
        F.sum("total_price").cast(MONEY).alias("revenue"))
    base = product.join(sold, "product_key")
    return base.select(
        "product_key", "product_name",
        F.col("product_category").alias("category"),
        F.col("product_brand").alias("brand"),
        "units_sold", "revenue",
        F.col("product_rating").cast("double").alias("rating"),
        F.col("product_reviews").alias("reviews"),
        rank([F.desc("units_sold"), F.desc("revenue"), "product_key"], "units_rank"))


def customer_sales(fact: DataFrame, customer: DataFrame) -> DataFrame:
    totals = fact.groupBy("customer_key").agg(
        F.sum("total_price").cast(MONEY).alias("total_spent"),
        F.count("*").alias("orders"),
        F.avg("total_price").cast(MONEY).alias("avg_check"))
    return totals.join(customer, "customer_key").select(
        "customer_key",
        F.concat_ws(" ", "customer_first_name", "customer_last_name").alias("customer_name"),
        F.col("customer_country").alias("country"),
        "total_spent", "orders", "avg_check",
        rank([F.desc("total_spent"), "customer_key"], "spent_rank"))


def sales_time(fact: DataFrame, calendar: DataFrame) -> DataFrame:
    monthly = (
        fact.join(
            calendar, "date_key"
        )
        .groupBy("year", "month").agg(
            F.sum("total_price").cast(MONEY).alias("revenue"),
            F.sum("quantity").alias("units_sold"),
            F.count("*").alias("orders"),
            F.avg("total_price").cast(MONEY).alias("avg_order_value"),
            F.avg("quantity").alias("avg_order_quantity")))
    by_period = Window.orderBy("year", "month")
    prev = F.lag("revenue").over(by_period)
    return monthly.select(
        "year", "month", "revenue", "units_sold", "orders", "avg_order_value",
        "avg_order_quantity",
        prev.alias("prev_month_revenue"),
        F.when(prev != 0, (F.col("revenue") - prev) / prev * 100)
            .cast("double").alias("revenue_change_pct"))


def store_sales(fact: DataFrame, store: DataFrame) -> DataFrame:
    totals = fact.groupBy("store_key").agg(
        F.sum("total_price").cast(MONEY).alias("revenue"),
        F.count("*").alias("orders"),
        F.avg("total_price").cast(MONEY).alias("avg_check"))
    return totals.join(store, "store_key").select(
        "store_key", "store_name",
        F.col("store_city").alias("city"),
        F.col("store_state").alias("state"),
        F.col("store_country").alias("country"),
        "revenue", "orders", "avg_check",
        rank([F.desc("revenue"), "store_key"], "revenue_rank"))


def supplier_sales(fact: DataFrame, supplier: DataFrame) -> DataFrame:
    totals = fact.groupBy("supplier_key").agg(
        F.sum("total_price").cast(MONEY).alias("revenue"),
        F.count("*").alias("orders"),
        F.avg("unit_price").cast(MONEY).alias("avg_product_price"))
    return totals.join(supplier, "supplier_key").select(
        "supplier_key", "supplier_name",
        F.col("supplier_country").alias("country"),
        "revenue", "orders", "avg_product_price",
        rank([F.desc("revenue"), "supplier_key"], "revenue_rank"))


def product_quality(fact: DataFrame, product: DataFrame) -> DataFrame:
    units = fact.groupBy("product_key").agg(F.sum("quantity").alias("units_sold"))
    base = product.join(units, "product_key").select(
        "product_key", "product_name",
        F.col("product_category").alias("category"),
        F.col("product_rating").cast("double").alias("rating"),
        F.col("product_reviews").alias("reviews"),
        "units_sold")
    corr = base.agg(F.corr("rating", F.col("units_sold").cast("double"))
                    .alias("rating_sales_corr"))
    return base.crossJoin(corr).select(
        "product_key", "product_name", "category", "rating", "reviews", "units_sold",
        rank([F.desc("rating"), F.desc("reviews"), "product_key"], "rating_rank_desc"),
        rank([F.asc("rating"), F.desc("reviews"), "product_key"], "rating_rank_asc"),
        rank([F.desc("reviews"), F.desc("rating"), "product_key"], "reviews_rank"),
        "rating_sales_corr")


def build_reports(spark: SparkSession) -> dict:
    fact = read_postgres(spark, "fact_sales").cache()
    product = read_postgres(spark, "dim_product")
    return {
        "report_product_sales": product_sales(fact, product),
        "report_customer_sales": customer_sales(fact, read_postgres(spark, "dim_customer")),
        "report_sales_time": sales_time(fact, read_postgres(spark, "dim_date")),
        "report_store_sales": store_sales(fact, read_postgres(spark, "dim_store")),
        "report_supplier_sales": supplier_sales(fact, read_postgres(spark, "dim_supplier")),
        "report_product_quality": product_quality(fact, product),
    }
