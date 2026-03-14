%pip install pymongo

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit
from datetime import datetime
from pymongo import MongoClient
import json
import os
import uuid
from metadata_manager import add_metadata_entry, get_last_timestamp

S3_BUCKET = os.getenv("S3_BUCKET")
BASE_PATH = f"s3a://{S3_BUCKET}/landing"
MONGO_URI = os.getenv("MONGO_URI")

def ingest_meeting_requests():
    source_name = "meeting_requests"

    spark = SparkSession.builder \
        .appName("MeetingRequestsIngestion") \
        .getOrCreate()

    batch_id = str(uuid.uuid4())
    ingestion_timestamp = datetime.now()
    ingestion_date = ingestion_timestamp.strftime("%Y-%m-%d")
    landing_path = f"{BASE_PATH}/{source_name}/date={ingestion_date}/batch={batch_id}"

    # Read from MongoDB Atlas - only new records since last ingestion
    client = MongoClient(MONGO_URI)
    db = client["student_performance"]

    last_timestamp = get_last_timestamp(source_name)
    if last_timestamp:
        print(f"Ingesting new records since: {last_timestamp}")
        data = list(db["new_meeting_requests"].find({"timestamp": {"$gt": last_timestamp}}))
    else:
        print("First ingestion - fetching all records")
        data = list(db["new_meeting_requests"].find())
    client.close()

    if len(data) == 0:
        print("No new data available since last ingestion. Skipping.")
        return None

    # Remove MongoDB _id field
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

    record_count = df.count()
    print(f"Successfully ingested data to {landing_path}")
    print(f"Number of records ingested: {record_count}")

    last_timestamp = max(data, key=lambda x: x.get("timestamp", ""))["timestamp"]
    metadata = {
        "source_name": source_name,
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_timestamp.isoformat(),
        "ingestion_date": ingestion_date,
        "record_count": record_count,
        "last_timestamp": last_timestamp,
        "landing_path": landing_path
    }
    add_metadata_entry(metadata)

    return metadata

metadata = ingest_meeting_requests()
if metadata:
    print(f"Ingestion completed with batch ID: {metadata['batch_id']}")