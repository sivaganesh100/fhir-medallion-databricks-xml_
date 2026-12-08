# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

for layer, schema in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT 'FHIR XML project - {layer} layer'")
    print("schema ready:", f"{CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMAS['raw']}.{RAW_VOLUME} "
          f"COMMENT 'Raw FHIR XML API responses stored exactly as received, bucketed by resource and date'")
print("volume ready:", RAW_ROOT)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tbl('meta', 'api_call_log')} (
  run_id              STRING    COMMENT 'Unique id of one extraction run',
  resource_type       STRING,
  window_start        DATE      COMMENT 'Start of the _lastUpdated day window',
  window_end          DATE,
  page_number         INT,
  api_url_or_params   STRING    COMMENT 'Exact URL called, including query parameters',
  http_status         INT,
  records_in_page     INT,
  api_called_at       TIMESTAMP COMMENT 'When the API request was sent',
  saved_at            TIMESTAMP COMMENT 'When the response file was saved',
  raw_file_path       STRING,
  status              STRING,
  error_message       STRING
) COMMENT 'Audit log of every FHIR API call'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tbl('meta', 'pipeline_run_log')} (
  run_id          STRING,
  step_name       STRING    COMMENT 'e.g. bronze_Patient, silver_Patient, gold_views',
  layer           STRING,
  resource_type   STRING,
  started_at      TIMESTAMP,
  finished_at     TIMESTAMP,
  rows_read       BIGINT,
  rows_written    BIGINT,
  status          STRING,
  message         STRING
) COMMENT 'Audit log of every pipeline step'
""")
print("log tables ready")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'fhirx*'"))

test_path = f"{RAW_ROOT}/_write_test.txt"
dbutils.fs.put(test_path, "ok", overwrite=True)
print("volume write test:", dbutils.fs.head(test_path))
dbutils.fs.rm(test_path)

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMAS['meta']}"))

# COMMAND ----------

