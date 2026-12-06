import os

from common import get_spark
from reports import build_reports


def main():
    spark = get_spark("reports-mongo")
    uri = (f"mongodb://{os.environ['MONGO_USER']}:{os.environ['MONGO_PASSWORD']}"
           f"@{os.getenv('MONGO_HOST', 'mongodb')}:27017/?authSource=admin")
    for collection, frame in build_reports(spark).items():
        (frame.write.format("mongodb")
         .option("connection.uri", uri)
         .option("database", os.environ["MONGO_DB"])
         .option("collection", collection)
         .mode("overwrite").save())
        print(f"Wrote {collection}")
    spark.stop()


if __name__ == "__main__":
    main()
