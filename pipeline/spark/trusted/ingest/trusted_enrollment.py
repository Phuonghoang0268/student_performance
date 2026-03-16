import os
import boto3
import duckdb
import pandas as pd
from pyspark.sql import SparkSession
from preprocess.preprocess_enrollment import preprocessing_pipeline
from metadata_manager import add_metadata_entry
from datetime import datetime

S3_BUCKET = os.getenv("S3_BUCKET")
if not S3_BUCKET:
    raise ValueError("S3_BUCKET environment variable is not set or empty")

AWS_REGION  = os.getenv("AWS_REGION", "eu-central-1")
duckdb_path = os.getenv("TRUSTED_DB_PATH", "/data/trusted/databases/trusted_data.db")


def get_latest_batch_path(bucket: str, prefix: str) -> str:
    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )
    date_resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix + "/", Delimiter="/")
    date_prefixes = [cp["Prefix"] for cp in date_resp.get("CommonPrefixes", []) if "date=" in cp["Prefix"]]
    if not date_prefixes:
        raise FileNotFoundError(f"No date= partitions found under s3://{bucket}/{prefix}/")
    latest_date_prefix = sorted(date_prefixes)[-1]

    batch_resp = s3.list_objects_v2(Bucket=bucket, Prefix=latest_date_prefix, Delimiter="/")
    batch_prefixes = [cp["Prefix"] for cp in batch_resp.get("CommonPrefixes", []) if "batch=" in cp["Prefix"]]
    if not batch_prefixes:
        raise FileNotFoundError(f"No batch= partitions found under s3://{bucket}/{latest_date_prefix}")

    latest_batch = None
    latest_time  = None
    for bp in batch_prefixes:
        obj_resp = s3.list_objects_v2(Bucket=bucket, Prefix=bp, MaxKeys=1)
        for obj in obj_resp.get("Contents", []):
            if latest_time is None or obj["LastModified"] > latest_time:
                latest_time  = obj["LastModified"]
                latest_batch = bp

    if not latest_batch:
        raise FileNotFoundError(f"No objects found in batch prefixes under s3://{bucket}/{latest_date_prefix}")
    return f"s3a://{bucket}/{latest_batch.rstrip('/')}"


landing_path = get_latest_batch_path(S3_BUCKET, "landing/sis_enrollment")
print(f"Reading from: {landing_path}")

spark = SparkSession.builder \
    .appName("EnrollmentProcessing") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

df = spark.read.format("delta").load(landing_path)
pdf = df.toPandas()
spark.stop()

pdf = preprocessing_pipeline(pdf)

conn = duckdb.connect(duckdb_path)
conn.execute("""
    CREATE TABLE IF NOT EXISTS trusted_enrollment (
        student_id   VARCHAR(20)  NOT NULL,
        course_code  VARCHAR(20)  NOT NULL,
        semester     VARCHAR(50)  NOT NULL,
        is_taking    BOOLEAN      NOT NULL,
        grade        DECIMAL(5,2) CHECK (grade >= 0),
        PRIMARY KEY (student_id, course_code, semester)
    );
""")
conn.execute("DELETE FROM trusted_enrollment")
conn.execute("INSERT INTO trusted_enrollment SELECT * FROM pdf")
count = conn.execute("SELECT COUNT(*) FROM trusted_enrollment").fetchone()[0]
print(f"{count} rows inserted into trusted_enrollment")
conn.close()

metadata = {
    "source_name":         "trusted_enrollment",
    "batch_id":            datetime.now().strftime('%Y%m%d%H%M%S'),
    "ingestion_timestamp": datetime.now().isoformat(),
    "ingestion_date":      datetime.now().strftime('%Y-%m-%d'),
    "record_count":        len(pdf),
    "temporal_path":       landing_path,
    "trusted_zone_path":   duckdb_path,
    "persistent_path":     "",
    "process_status":      "CLEANED_AND_SAVED_TO_TRUSTED",
    "error_message":       None,
    "promotion_timestamp": None,
    "error_timestamp":     None
}
try:
    add_metadata_entry(metadata)
except Exception as e:
    print("Metadata logging failed:", e)
