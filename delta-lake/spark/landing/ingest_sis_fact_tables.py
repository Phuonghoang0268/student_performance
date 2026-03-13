from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
import uuid
import os
from dotenv import load_dotenv
from metadata_manager import add_metadata_entry

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET")
BASE_PATH = f"s3a://{S3_BUCKET}/landing"

RDS_HOST = os.getenv("RDS_HOST")
RDS_PASSWORD = os.getenv("POSTGRES_PASSWORD")
RDS_URL = f"jdbc:postgresql://{RDS_HOST}:5432/student_performance"

AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION")

FACT_TABLES = ['dropouts', 'enrollment', 'evaluations', 'graduations', 'leave_of_absence', 'student_enrollment']

def init_spark():
    spark = SparkSession.builder \
        .appName("SISFactTablesIngestion") \
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{AWS_REGION}.amazonaws.com") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    return spark

def ingest_data(spark, source_name, table_name):
    print(f"[INGESTION TASK] Ingesting data for source: {source_name}")

    batch_id = str(uuid.uuid4())
    ingestion_timestamp = datetime.now()
    ingestion_date = ingestion_timestamp.strftime("%Y-%m-%d")
    landing_path = f"{BASE_PATH}/{source_name}/date={ingestion_date}/batch={batch_id}"

    df = spark.read.format("jdbc") \
        .option("url", RDS_URL) \
        .option("dbtable", table_name) \
        .option("user", "postgres") \
        .option("password", RDS_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .load()

    df = df.withColumn("_source_name", lit(source_name)) \
           .withColumn("_batch_id", lit(batch_id)) \
           .withColumn("_ingestion_timestamp", lit(ingestion_timestamp.isoformat())) \
           .withColumn("_ingestion_date", lit(ingestion_date))

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(landing_path)

    print(f"[INGESTION TASK] Successfully ingested data to {landing_path}")

    record_count = df.count()
    metadata = {
        "source_name": source_name,
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_timestamp.isoformat(),
        "ingestion_date": ingestion_date,
        "record_count": record_count,
        "landing_path": landing_path,
    }
    add_metadata_entry(metadata)
    print(f"[INGESTION TASK] Completed {source_name} with batch ID: {metadata['batch_id']}")

if __name__ == "__main__":
    spark = init_spark()
    for table in FACT_TABLES:
        ingest_data(spark, f"sis_{table}", table)