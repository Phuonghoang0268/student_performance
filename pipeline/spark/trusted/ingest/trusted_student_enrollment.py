import os
import duckdb
from pyspark.sql import SparkSession
from preprocess.preprocess_student_enrollment import preprocessing_pipeline
from metadata_manager import add_metadata_entry
from datetime import datetime

S3_BUCKET = os.getenv("S3_BUCKET")
landing_path = f"s3a://{S3_BUCKET}/landing/sis_student_enrollment/"
duckdb_path = os.getenv("TRUSTED_DB_PATH", "/data/trusted/databases/trusted_data.db")

# Spark Session - let SparkSubmit handle the configuration
spark = SparkSession.builder \
    .appName("StudentEnrollmentProcessing") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Read latest data from S3 Delta Lake
df = spark.read.format("delta").load(landing_path)

# Convert to Pandas and clean
pdf = df.toPandas()
pdf = preprocessing_pipeline(pdf)

# Write to DuckDB
conn = duckdb.connect(duckdb_path)
conn.execute("""
    CREATE TABLE IF NOT EXISTS trusted_student_enrollment (
        student_id     VARCHAR,
        academic_year  VARCHAR,
        year           INTEGER,
        major          VARCHAR
    );
""")
conn.execute("DELETE FROM trusted_student_enrollment")
conn.register('pdf_df', pdf)
conn.execute("INSERT INTO trusted_student_enrollment SELECT * FROM pdf_df")

count = conn.execute("SELECT COUNT(*) FROM trusted_student_enrollment").fetchone()[0]
print(f"{count} rows inserted into trusted_student_enrollment")
conn.close()

# Metadata
metadata = {
    "source_name":         "trusted_student_enrollment",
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

spark.stop()