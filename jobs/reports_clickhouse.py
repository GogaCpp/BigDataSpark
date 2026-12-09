import os
import urllib.request

from common import get_spark
from reports import build_reports


def truncate_table(table: str) -> None:
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    db = os.environ["CLICKHOUSE_DB"]
    user = os.environ["CLICKHOUSE_USER"]
    password = os.environ["CLICKHOUSE_PASSWORD"]
    req = urllib.request.Request(
        f"http://{host}:{port}/?database={db}",
        data=f"TRUNCATE TABLE {table}".encode(),
        headers={
            "X-ClickHouse-User": user,
            "X-ClickHouse-Key": password,
        },
    )
    urllib.request.urlopen(req).read()


def main():
    spark = get_spark("reports-clickhouse")
    url = (f"jdbc:clickhouse://{os.getenv('CLICKHOUSE_HOST', 'clickhouse')}"
           f":{os.getenv('CLICKHOUSE_HTTP_PORT', '8123')}/{os.environ['CLICKHOUSE_DB']}"
           "?compress=0")
    for table, frame in build_reports(spark).items():
        truncate_table(table)
        (frame.write.format("jdbc")
         .option("url", url)
         .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
         .option("user", os.environ["CLICKHOUSE_USER"])
         .option("password", os.environ["CLICKHOUSE_PASSWORD"])
         .option("dbtable", table)
         .option("batchsize", "1000")
         .option("isolationLevel", "NONE")
         .mode("append").save())
        print(f"Wrote {table}")
    spark.stop()


if __name__ == "__main__":
    main()
