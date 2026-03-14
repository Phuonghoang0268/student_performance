import json
import os
from datetime import datetime
import boto3
from botocore.exceptions import ClientError

S3_BUCKET = os.getenv("S3_BUCKET")
METADATA_KEY = "metadata/landing/catalog.json"

def _get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION")
    )

def read_current_metadata():
    s3 = _get_s3_client()
    try:
        response = s3.get_object(Bucket=S3_BUCKET, Key=METADATA_KEY)
        return json.loads(response["Body"].read().decode("utf-8"))
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            print("[METADATA MANAGER] Initialized metadata file")
            return []
        raise

def write_metadata(metadata_list):
    s3 = _get_s3_client()
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=METADATA_KEY,
        Body=json.dumps(metadata_list, indent=2).encode("utf-8")
    )

def add_metadata_entry(entry):
    metadata_list = read_current_metadata()
    metadata_list.append(entry)
    write_metadata(metadata_list)
    print(f"[METADATA MANAGER] Added metadata entry for batch {entry.get('batch_id')}")

def update_metadata_entry(batch_id, updates):
    metadata_list = read_current_metadata()
    for i, entry in enumerate(metadata_list):
        if entry.get("batch_id") == batch_id:
            metadata_list[i].update(updates)
            write_metadata(metadata_list)
            print(f"[METADATA MANAGER] Updated metadata for batch {batch_id}")
            return True
    print(f"[METADATA MANAGER] Warning: Batch {batch_id} not found in metadata")
    return False

def generate_metadata_summary():
    metadata_list = read_current_metadata()
    summary = {}
    for entry in metadata_list:
        source = entry.get("source_name")
        date = entry.get("ingestion_date", "")
        month = date[:7] if len(date) >= 7 else "unknown"
        record_count = entry.get("record_count", 0)
        key = f"{source}_{month}"
        if key not in summary:
            summary[key] = {
                "source_name": source,
                "month": month,
                "batch_count": 0,
                "total_records": 0,
            }
        summary[key]["batch_count"] += 1
        summary[key]["total_records"] += record_count

    summary_list = list(summary.values())
    summary_list.sort(key=lambda x: (x["source_name"], x["month"]), reverse=True)

    timestamp = datetime.now()
    summary_key = f"metadata/landing/summary_{timestamp.strftime('%Y-%m-%d_%H-%M-%S')}.json"
    s3 = _get_s3_client()
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=summary_key,
        Body=json.dumps(summary_list, indent=2).encode("utf-8")
    )
    print(f"[METADATA MANAGER] Generated metadata summary at s3://{S3_BUCKET}/{summary_key}")
    return summary_list

def get_last_timestamp(source_name):
    metadata_list = read_current_metadata()
    for entry in metadata_list[::-1]:
        if entry.get("source_name") == source_name:
            return entry.get("last_timestamp")
    return None