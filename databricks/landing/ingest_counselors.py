from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
from pymongo import MongoClient
import json
import os
import uuid
from metadata_manager import add_metadata_entry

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

    client = MongoClient(MONGO_URI)
    db = client["student_performance"]
    data = list(db["counselor_profiles"].find())
    client.close()

    for doc in data:
        doc.pop("_id", None)

    json_data = [json.dumps(doc) for doc in data]
    rdd = spark.sparkContext.parallelize(json_data)
    df = spark.read.json(rdd)

    df = df.withColumn("_source_name", lit(source_name)) \
           .withColumn("_batch_id", lit(batch_id)) \
           .withColumn("_ingestion_timestamp", lit(ingestion_timestamp.isoformat())) \
           .withColumn("_ingestion_date", lit(ingestion_date))

    df.write.format("delta").mode("overwrite").save(landing_path)

    print(f"Successfully ingested data to {landing_path}")

    record_count = df.count()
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

metadata = ingest_counselors()
print(f"Ingestion completed with batch ID: {metadata['batch_id']}")