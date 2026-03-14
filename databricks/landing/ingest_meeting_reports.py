from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
import os
import uuid
from metadata_manager import add_metadata_entry

S3_BUCKET = os.getenv("S3_BUCKET")
BASE_PATH = f"s3a://{S3_BUCKET}/landing"
PDF_PATH = f"s3a://{S3_BUCKET}/raw/counseling_reports/"

def ingest_meeting_reports():
    source_name = "meeting_reports"

    spark = SparkSession.builder \
        .appName("MeetingReportsIngestion") \
        .getOrCreate()

    batch_id = str(uuid.uuid4())
    ingestion_timestamp = datetime.now()
    ingestion_date = ingestion_timestamp.strftime("%Y-%m-%d")
    landing_path = f"{BASE_PATH}/{source_name}/date={ingestion_date}/batch={batch_id}"

    # Read PDFs directly from S3
    df = spark.read \
        .format("binaryFile") \
        .option("pathGlobFilter", "*.pdf") \
        .load(PDF_PATH)

    df = df.withColumn("_source_name", lit(source_name)) \
           .withColumn("_batch_id", lit(batch_id)) \
           .withColumn("_ingestion_timestamp", lit(ingestion_timestamp.isoformat())) \
           .withColumn("_ingestion_date", lit(ingestion_date))

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(landing_path)

    record_count = df.count()
    print(f"[INGESTION TASK] Successfully ingested data to {landing_path}")
    print(f"[INGESTION TASK] Number of records ingested: {record_count}")

    metadata = {
        "source_name": source_name,
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_timestamp.isoformat(),
        "ingestion_date": ingestion_date,
        "record_count": record_count,
        "landing_path": landing_path
    }
    add_metadata_entry(metadata)

    return metadata

metadata = ingest_meeting_reports()
print(f"[INGESTION TASK] Ingestion completed with batch ID: {metadata['batch_id']}")