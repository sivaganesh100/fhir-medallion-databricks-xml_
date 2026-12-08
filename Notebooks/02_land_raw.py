# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

import os, zipfile
from pyspark.sql import functions as F

dbutils.widgets.text("zip_file_name", RAW_ZIP_NAME)
ZIP_NAME = dbutils.widgets.get("zip_file_name").strip()
zip_path = f"{RAW_ROOT}/{ZIP_NAME}"

if os.path.exists(zip_path):
    count = 0
    with zipfile.ZipFile(zip_path) as zf:
        for m in zf.infolist():
            if m.is_dir():
                continue
            target = os.path.join(RAW_ROOT, m.filename)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with zf.open(m) as src, open(target, "wb") as dst:
                dst.write(src.read())
            count += 1
    archive_dir = f"{RAW_ROOT}/_archive"
    os.makedirs(archive_dir, exist_ok=True)
    archived = f"{archive_dir}/{now_utc().strftime('%Y%m%dT%H%M%SZ')}_{ZIP_NAME}"
    dbutils.fs.mv(zip_path, archived)
    print(f"Extracted {count} files into {RAW_ROOT}")
    print(f"Zip archived to {archived}")
else:
    print(f"No zip found at {zip_path} - nothing to extract (already processed?)")

# COMMAND ----------

manifest_glob = f"{RAW_ROOT}/_manifest/*.jsonl"
m = (spark.read.json(manifest_glob)
     .select("run_id", "resource_type",
             F.to_date("window_start").alias("window_start"),
             F.to_date("window_end").alias("window_end"),
             F.col("page_number").cast("int").alias("page_number"),
             F.col("api_url_or_params").cast("string").alias("api_url_or_params"),
             F.col("http_status").cast("int").alias("http_status"),
             F.col("records_in_page").cast("int").alias("records_in_page"),
             F.to_timestamp("api_called_at").alias("api_called_at"),
             F.to_timestamp("saved_at").alias("saved_at"),
             F.col("raw_file_path").cast("string").alias("raw_file_path"),
             F.col("status").cast("string").alias("status"),
             F.col("error_message").cast("string").alias("error_message")))
m.createOrReplaceTempView("manifest_src")

spark.sql(f"""
MERGE INTO {tbl('meta', 'api_call_log')} t
USING manifest_src s
ON  t.run_id = s.run_id AND t.resource_type = s.resource_type
AND t.window_start = s.window_start AND t.page_number = s.page_number
WHEN NOT MATCHED THEN INSERT *
""")
print("api_call_log updated")

# COMMAND ----------

display(spark.sql(f"""
SELECT resource_type, window_start, status, COUNT(*) AS pages, SUM(records_in_page) AS records,
       MIN(api_called_at) AS first_call, MAX(saved_at) AS last_save
FROM {tbl('meta', 'api_call_log')}
GROUP BY ALL ORDER BY resource_type, window_start
"""))
display(dbutils.fs.ls(RAW_ROOT))