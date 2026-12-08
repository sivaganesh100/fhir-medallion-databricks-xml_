# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource_type", "Patient")
dbutils.widgets.text("pipeline_run_id", "")

RESOURCE = dbutils.widgets.get("resource_type").strip()
assert RESOURCE in RESOURCES, f"resource_type must be one of {RESOURCES}"
PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or ("manual_" + uuid.uuid4().hex[:8])
BRONZE_TABLE = tbl("bronze", RESOURCE.lower())
print("Loading", RESOURCE, "(XML) into", BRONZE_TABLE, "| pipeline_run_id:", PIPELINE_RUN_ID)

# COMMAND ----------

from pyspark.sql import functions as F, types as T

started_at = now_utc()
raw_glob = f"{RAW_ROOT}/{RESOURCE}/load_date=*/run_id=*/page_*.xml"

# 1) Read each raw page file as ONE whole text value, keeping its path
pages = (spark.read.format("binaryFile").load(raw_glob)
         .select(F.col("content").cast("string").alias("bundle_xml"),
                 F.regexp_extract(F.col("path"), rf"{RAW_VOLUME}/(.*)$", 1).alias("raw_file_path")))
print("page files found:", pages.count())

# 2) Skip files already loaded earlier (makes re-runs safe = incremental)
if spark.catalog.tableExists(BRONZE_TABLE):
    already = spark.table(BRONZE_TABLE).select("raw_file_path").distinct()
    pages = pages.join(already, "raw_file_path", "left_anti")

# 3) Split each page (an XML "Bundle") into one row per record; keep each record's XML
entry_type = T.ArrayType(T.StructType([
    T.StructField("bundle_id", T.StringType()),
    T.StructField("full_url", T.StringType()),
    T.StructField("resource_type", T.StringType()),
    T.StructField("resource_id", T.StringType()),
    T.StructField("version_id", T.StringType()),
    T.StructField("source_last_updated", T.StringType()),
    T.StructField("resource_xml", T.StringType()),
]))

def split_bundle(xml_text):
    import xml.etree.ElementTree as ET
    ns = "{http://hl7.org/fhir}"
    ET.register_namespace("", "http://hl7.org/fhir")
    if not xml_text:
        return []
    root = ET.fromstring(xml_text.encode("utf-8"))
    bid = root.find(ns + "id")
    bundle_id = bid.get("value") if bid is not None else None
    out = []
    for entry in root.findall(ns + "entry"):
        wrap = entry.find(ns + "resource")
        if wrap is None or len(wrap) == 0:
            continue
        res = wrap[0]
        def val(path):
            el = res.find(path)
            return el.get("value") if el is not None else None
        full = entry.find(ns + "fullUrl")
        out.append((bundle_id,
                    full.get("value") if full is not None else None,
                    res.tag.replace(ns, ""),
                    val(ns + "id"),
                    val(ns + "meta/" + ns + "versionId"),
                    val(ns + "meta/" + ns + "lastUpdated"),
                    ET.tostring(res, encoding="unicode")))
    return out

split_bundle_udf = F.udf(split_bundle, entry_type)

records = (pages
    .withColumn("entries", split_bundle_udf("bundle_xml"))
    .select("raw_file_path", F.explode("entries").alias("e"))
    .select("raw_file_path", "e.*")
    .filter(F.col("resource_type") == RESOURCE)
    .withColumn("source_last_updated", F.to_timestamp("source_last_updated"))
    .withColumn("load_date", F.to_date(F.regexp_extract("raw_file_path", r"load_date=(\d{4}-\d{2}-\d{2})", 1)))
    .withColumn("source_run_id", F.regexp_extract("raw_file_path", r"run_id=([^/]+)", 1))
    .withColumn("page_number", F.regexp_extract("raw_file_path", r"page_(\d+)\.xml", 1).cast("int"))
    .withColumn("record_hash", F.sha2(F.col("resource_xml"), 256)))

# 4) Add the required metadata columns from the API call log
log = (spark.table(tbl("meta", "api_call_log"))
       .select("raw_file_path",
               F.col("api_called_at").alias("extraction_timestamp"),
               "api_url_or_params",
               F.col("saved_at").alias("raw_saved_at")))

bronze_df = (records.join(log, "raw_file_path", "left")
    .withColumn("bronze_loaded_at", F.current_timestamp())
    .withColumn("pipeline_run_id", F.lit(PIPELINE_RUN_ID))
    .select("resource_type", "resource_id", "version_id", "source_last_updated", "record_hash",
            "resource_xml", "full_url", "bundle_id", "load_date", "source_run_id", "page_number",
            "raw_file_path", "extraction_timestamp", "api_url_or_params", "raw_saved_at",
            "bronze_loaded_at", "pipeline_run_id"))

# 5) Save as a Delta table (append)
rows_written = bronze_df.count()
if rows_written > 0:
    bronze_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(BRONZE_TABLE)

# 6) Log this step in pipeline_run_log
log_row = [(PIPELINE_RUN_ID, f"bronze_{RESOURCE}", "bronze", RESOURCE, started_at, now_utc(),
            rows_written, rows_written, "SUCCESS", f"appended {rows_written} rows to {BRONZE_TABLE}")]
spark.createDataFrame(log_row, schema=spark.table(tbl("meta", "pipeline_run_log")).schema) \
     .write.mode("append").saveAsTable(tbl("meta", "pipeline_run_log"))
print(f"{RESOURCE}: appended {rows_written} new rows to {BRONZE_TABLE}")

# COMMAND ----------

display(spark.sql(f"""
SELECT load_date, COUNT(*) AS records, COUNT(DISTINCT resource_id) AS distinct_ids,
       MIN(extraction_timestamp) AS first_api_call, MAX(bronze_loaded_at) AS loaded_at
FROM {BRONZE_TABLE} GROUP BY load_date ORDER BY load_date"""))
display(spark.table(BRONZE_TABLE).select("resource_id", "version_id", "api_url_or_params", "resource_xml").limit(5))