import json
import os
from pymongo import MongoClient
import os


password = os.environ.get("MONGO_PASSWORD")
CONN = f"mongodb+srv://fcnrt2001_db_user:{password}@student-performance.whxoodr.mongodb.net/student_performance"
DATA_DIR = os.path.expanduser("~/other/Student_Performance/data-simulation/mongo/data")

client = MongoClient(CONN)
db = client["student_performance"]

for filename in os.listdir(DATA_DIR):
    if filename.endswith(".json"):
        collection_name = filename.replace(".json", "")
        filepath = os.path.join(DATA_DIR, filename)
        with open(filepath) as f:
            data = json.load(f)
        if isinstance(data, list):
            db[collection_name].insert_many(data)
        else:
            db[collection_name].insert_one(data)
        print(f"Imported {collection_name}: {len(data) if isinstance(data, list) else 1} records")

client.close()
print("Done!")