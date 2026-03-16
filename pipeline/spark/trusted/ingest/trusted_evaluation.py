import os
import duckdb
import pandas as pd
from pyspark.sql import SparkSession
from preprocess.preprocess_evaluation import preprocessing_pipeline
from metadata_manager import add_metadata_entry
from datetime import datetime
import logging

log = logging.getLogger(__name__)

S3_BUCKET = os.getenv("S3_BUCKET")
landing_path = f"s3a://{S3_BUCKET}/landing/sis_evaluations/"
duckdb_path = os.getenv("TRUSTED_DB_PATH", "/data/trusted/databases/trusted_data.db")

# Spark Session - let SparkSubmit handle the configuration
spark = SparkSession.builder \
    .appName("EvaluationsProcessing") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Read latest data from S3 Delta Lake
df_eval = spark.read.format("delta").load(landing_path)

# Convert to Pandas and clean
pdf_eval = df_eval.toPandas()
pdf_eval = preprocessing_pipeline(pdf_eval)

log.info(f"Length of pdf_eval: {len(pdf_eval)}")
print(len(pdf_eval))

# Write to DuckDB
conn = duckdb.connect(duckdb_path)
conn.execute("""
    CREATE TABLE IF NOT EXISTS trusted_evaluation (
        evaluation_id INTEGER,
        student_id    TEXT,
        course_code   TEXT,
        evaluation    TEXT,
        weight        FLOAT,
        score         FLOAT
    );
""")
conn.execute("DELETE FROM trusted_evaluation")
conn.register('pdf_eval', pdf_eval)
conn.execute("INSERT INTO trusted_evaluation SELECT * FROM pdf_eval")

count = conn.execute("SELECT COUNT(*) FROM trusted_evaluation").fetchone()[0]
print(f"{count} rows inserted into trusted_evaluation")
conn.close()

# Metadata
metadata = {
    "source_name":         "trusted_evaluation",
    "batch_id":            datetime.now().strftime('%Y%m%d%H%M%S'),
    "ingestion_timestamp": datetime.now().isoformat(),
    "ingestion_date":      datetime.now().strftime('%Y-%m-%d'),
    "record_count":        len(pdf_eval),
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