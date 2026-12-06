import os

from pyspark.sql import DataFrame, SparkSession


def get_spark(app_name: str) -> SparkSession:
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def postgres_options() -> dict:
    return {
        "url": (f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}"
                f":{os.getenv('POSTGRES_PORT', '5432')}/{os.environ['POSTGRES_DB']}"),
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def read_postgres(spark: SparkSession, table: str) -> DataFrame:
    return (spark.read.format("jdbc").options(**postgres_options())
            .option("dbtable", f"public.{table}").load())


def write_postgres(frame: DataFrame, table: str) -> None:
    (frame.write.format("jdbc").options(**postgres_options())
     .option("dbtable", f"public.{table}")
     .option("batchsize", "1000")
     .mode("overwrite").save())
