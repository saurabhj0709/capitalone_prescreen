import argparse
import os
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description="Validate a Parquet dataset in S3")
    parser.add_argument("s3_path", help="S3 path of the completed extraction run")
    args = parser.parse_args()
    s3_path = args.s3_path
    if s3_path.startswith("s3://"):
        s3_path = "s3a://" + s3_path[len("s3://"):]

    spark = (
        SparkSession.builder
        .appName("PrescreenValidation")
        .config("spark.hadoop.fs.s3a.endpoint.region",
                os.environ.get("AWS_DEFAULT_REGION", "ap-south-1"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.read.parquet(s3_path)
        print("Number of rows:", df.count(), flush=True)
        print("Number of columns:", len(df.columns), flush=True)
        print("\nFirst 5 rows:", flush=True)
        #df.show(5, truncate=False, vertical=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()