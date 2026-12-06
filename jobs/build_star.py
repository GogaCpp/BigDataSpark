from pyspark.sql import functions as F

from common import get_spark, read_postgres, write_postgres

STORE_ATTRS = ["store_name", "store_location", "store_city", "store_state",
               "store_country", "store_phone", "store_email"]
SUPPLIER_ATTRS = ["supplier_name", "supplier_contact", "supplier_email",
                  "supplier_phone", "supplier_address", "supplier_city",
                  "supplier_country"]


def file_key(id_column: str):
    return F.col("file_no").cast("long") * 100000 + F.col(id_column).cast("long")


def main():
    spark = get_spark("build-star")
    raw = (read_postgres(spark, "mock_data")
           .withColumn("customer_key", file_key("sale_customer_id"))
           .withColumn("seller_key", file_key("sale_seller_id"))
           .withColumn("product_key", file_key("sale_product_id"))
           .withColumn("store_key", F.xxhash64(*STORE_ATTRS))
           .withColumn("supplier_key", F.xxhash64(*SUPPLIER_ATTRS))
           .withColumn("date_key", F.date_format("sale_date", "yyyyMMdd").cast("int"))
           .cache())

    dim_customer = raw.select(
        "customer_key", "customer_first_name", "customer_last_name", "customer_age",
        "customer_email", "customer_country", "customer_postal_code",
        "customer_pet_type", "customer_pet_name", "customer_pet_breed",
    ).dropDuplicates(["customer_key"])

    dim_seller = raw.select(
        "seller_key", "seller_first_name", "seller_last_name", "seller_email",
        "seller_country", "seller_postal_code",
    ).dropDuplicates(["seller_key"])

    dim_product = raw.select(
        "product_key", "product_name", "product_category", "pet_category",
        "product_brand", "product_color", "product_size", "product_material",
        "product_weight", "product_price", "product_description",
        "product_rating", "product_reviews", "product_release_date",
        "product_expiry_date",
        F.col("product_quantity").alias("product_stock"),
    ).dropDuplicates(["product_key"])

    dim_store = raw.select("store_key", *STORE_ATTRS).dropDuplicates(["store_key"])
    dim_supplier = raw.select("supplier_key", *SUPPLIER_ATTRS).dropDuplicates(["supplier_key"])

    dim_date = (raw.select("date_key", F.col("sale_date").alias("date"))
                .dropDuplicates(["date_key"])
                .withColumn("year", F.year("date"))
                .withColumn("quarter", F.quarter("date"))
                .withColumn("month", F.month("date"))
                .withColumn("month_name", F.date_format("date", "MMMM"))
                .withColumn("day", F.dayofmonth("date"))
                .withColumn("day_of_week", F.date_format("date", "EEEE")))

    fact_sales = raw.select(
        file_key("id").alias("sale_key"),
        "customer_key", "seller_key", "product_key", "store_key", "supplier_key",
        "date_key",
        F.col("sale_quantity").alias("quantity"),
        F.col("product_price").alias("unit_price"),
        F.col("sale_total_price").alias("total_price"),
    )

    tables = [
        ("dim_customer", dim_customer), ("dim_seller", dim_seller),
        ("dim_product", dim_product), ("dim_store", dim_store),
        ("dim_supplier", dim_supplier), ("dim_date", dim_date),
        ("fact_sales", fact_sales),
    ]
    for name, frame in tables:
        print(f"Writing {name}: {frame.count()} rows")
        write_postgres(frame, name)
    spark.stop()


if __name__ == "__main__":
    main()
