from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
import os
import uuid
from dotenv import load_dotenv
from metadata_manager import add_metadata_entry

load_dotenv()

BASE_PATH = f"s3a://{os.getenv('S3_BUCKET')}/landing"
MONGO_URI = os.getenv("MONGO_URI")

def ingest_counselors():
    source_name = "counselor_api"

    spark = SparkSession.builder \
        .appName("CounselorsIngestion") \
        .getOrCreate()

    batch_id = str(uuid.uuid4())
    ingestion_timestamp = datetime.now()
    ingestion_date = ingestion_timestamp.strftime("%Y-%m-%d")
    landing_path = f"{BASE_PATH}/{source_name}/date={ingestion_date}/batch={batch_id}"

    df = spark.read.format("mongodb") \
        .option("spark.mongodb.read.connection.uri", MONGO_URI) \
        .option("database", "student_performance") \
        .option("collection", "counselor_profiles") \
        .load()

    df = df.withColumn("_source_name", lit(source_name)) \
           .withColumn("_batch_id", lit(batch_id)) \
           .withColumn("_ingestion_timestamp", lit(ingestion_timestamp.isoformat())) \
           .withColumn("_ingestion_date", lit(ingestion_date))

    df.write.format("delta").mode("overwrite").save(landing_path)

    print(f"Successfully ingested data to {landing_path}")
    return {"batch_id": batch_id, "landing_path": landing_path}

if __name__ == "__main__":
    result = ingest_counselors()
    print(f"Ingestion completed with batch ID: {result['batch_id']}")