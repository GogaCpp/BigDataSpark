import os

from common import get_spark
from reports import build_reports


def main():
    spark = get_spark("reports-clickhouse")
    url = (f"jdbc:clickhouse://{os.getenv('CLICKHOUSE_HOST', 'clickhouse')}"
           f":{os.getenv('CLICKHOUSE_HTTP_PORT', '8123')}/{os.environ['CLICKHOUSE_DB']}"
           "?compress=0")
    for table, frame in build_reports(spark).items():
        (frame.write.format("jdbc")
         .option("url", url)
         .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
         .option("user", os.environ["CLICKHOUSE_USER"])
         .option("password", os.environ["CLICKHOUSE_PASSWORD"])
         .option("dbtable", table)
         .option("batchsize", "1000")
         .option("isolationLevel", "NONE")
         .option("truncate", "true")
         .mode("overwrite").save())
        print(f"Wrote {table}")
    spark.stop()


if __name__ == "__main__":
    main()
