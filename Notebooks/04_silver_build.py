# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("resource_type", "Patient")
dbutils.widgets.text("pipeline_run_id", "")

RESOURCE = dbutils.widgets.get("resource_type").strip()
assert RESOURCE in RESOURCES, f"resource_type must be one of {RESOURCES}"
PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or ("manual_" + uuid.uuid4().hex[:8])

BRONZE_TABLE = tbl("bronze", RESOURCE.lower())
HIST_TABLE   = tbl("silver", f"{RESOURCE.lower()}_history")   # SCD2: all versions
CURRENT_VIEW = tbl("silver", RESOURCE.lower())                # current version only
WM_TABLE     = tbl("meta", "scd2_watermark")
print("Silver build (XML) for", RESOURCE, "->", HIST_TABLE)

# COMMAND ----------

def xs(path):
    """Read one value from the record's XML with an XPath (the 'value' attribute)."""
    return f"nullif(xpath_string(x, '{path}'), '')"
def ref_id(path, prefix):
    """'Patient/123' -> '123'"""
    return f"nullif(regexp_extract({xs(path)}, '{prefix}/([^/]+)$', 1), '')"

FLATTEN = {
    "Patient": {
        "gender":       xs("/Patient/gender/@value"),
        "birth_date":   f"try_cast({xs('/Patient/birthDate/@value')} AS DATE)",
        "family_name":  xs("/Patient/name[1]/family/@value"),
        "given_name":   xs("/Patient/name[1]/given[1]/@value"),
        "is_active":    f"try_cast({xs('/Patient/active/@value')} AS BOOLEAN)",
        "is_deceased":  f"try_cast({xs('/Patient/deceasedBoolean/@value')} AS BOOLEAN)",
        "city":         xs("/Patient/address[1]/city/@value"),
        "state":        xs("/Patient/address[1]/state/@value"),
        "country":      xs("/Patient/address[1]/country/@value"),
    },
    "Encounter": {
        "status":         xs("/Encounter/status/@value"),
        "class_code":     f"coalesce({xs('/Encounter/class/code/@value')}, {xs('/Encounter/class/display/@value')})",
        "encounter_type": f"coalesce({xs('/Encounter/type[1]/text/@value')}, {xs('/Encounter/type[1]/coding[1]/display/@value')})",
        "patient_id":     ref_id("/Encounter/subject/reference/@value", "Patient"),
        "period_start":   f"try_cast({xs('/Encounter/period/start/@value')} AS TIMESTAMP)",
        "period_end":     f"try_cast({xs('/Encounter/period/end/@value')} AS TIMESTAMP)",
        "reason":         f"coalesce({xs('/Encounter/reasonCode[1]/text/@value')}, {xs('/Encounter/reasonCode[1]/coding[1]/display/@value')})",
    },
    "Observation": {
        "status":         xs("/Observation/status/@value"),
        "category":       f"coalesce({xs('/Observation/category[1]/coding[1]/code/@value')}, {xs('/Observation/category[1]/text/@value')})",
        "obs_code":       xs("/Observation/code/coding[1]/code/@value"),
        "obs_name":       f"coalesce({xs('/Observation/code/text/@value')}, {xs('/Observation/code/coding[1]/display/@value')})",
        "patient_id":     ref_id("/Observation/subject/reference/@value", "Patient"),
        "encounter_id":   ref_id("/Observation/encounter/reference/@value", "Encounter"),
        "effective_at":   f"try_cast(coalesce({xs('/Observation/effectiveDateTime/@value')}, {xs('/Observation/effectivePeriod/start/@value')}) AS TIMESTAMP)",
        "value_numeric":  f"try_cast({xs('/Observation/valueQuantity/value/@value')} AS DOUBLE)",
        "value_unit":     f"coalesce({xs('/Observation/valueQuantity/unit/@value')}, {xs('/Observation/valueQuantity/code/@value')})",
        "value_text":     f"coalesce({xs('/Observation/valueString/@value')}, {xs('/Observation/valueCodeableConcept/text/@value')}, {xs('/Observation/valueCodeableConcept/coding[1]/display/@value')})",
    },
    "Condition": {
        "clinical_status":     xs("/Condition/clinicalStatus/coding[1]/code/@value"),
        "verification_status": xs("/Condition/verificationStatus/coding[1]/code/@value"),
        "condition_code":      xs("/Condition/code/coding[1]/code/@value"),
        "condition_name":      f"coalesce({xs('/Condition/code/text/@value')}, {xs('/Condition/code/coding[1]/display/@value')})",
        "patient_id":          ref_id("/Condition/subject/reference/@value", "Patient"),
        "encounter_id":        ref_id("/Condition/encounter/reference/@value", "Encounter"),
        "onset_at":            f"try_cast({xs('/Condition/onsetDateTime/@value')} AS TIMESTAMP)",
        "recorded_at":         f"try_cast({xs('/Condition/recordedDate/@value')} AS TIMESTAMP)",
    },
}
print("Columns for", RESOURCE, ":", list(FLATTEN[RESOURCE].keys()))

# COMMAND ----------

from pyspark.sql import functions as F, Window as W

started_at = now_utc()
spark.sql(f"""CREATE TABLE IF NOT EXISTS {WM_TABLE}
              (resource_type STRING, last_bronze_loaded_at TIMESTAMP, updated_at TIMESTAMP)""")

# 1) Only Bronze rows not processed before (incremental), with a valid id (cleaning)
wm = spark.sql(f"SELECT max(last_bronze_loaded_at) AS wm FROM {WM_TABLE} WHERE resource_type = '{RESOURCE}'").first()["wm"]
bronze = spark.table(BRONZE_TABLE).filter(F.col("resource_id").isNotNull())
if wm is not None:
    bronze = bronze.filter(F.col("bronze_loaded_at") > F.lit(wm))
new_wm = bronze.agg(F.max("bronze_loaded_at")).first()[0]

# 2) Remove the default XML namespace (so XPath is simple), flatten, and dedupe per daily load
X_EXPR = "regexp_replace(resource_xml, ' xmlns=\"[^\"]*\"', '')"
flat_cols = [F.expr(expr).alias(name) for name, expr in FLATTEN[RESOURCE].items()]
w = W.partitionBy("resource_id", "load_date").orderBy(F.col("source_last_updated").desc_nulls_last(),
                                                     F.col("extraction_timestamp").desc_nulls_last())
staged = (bronze.withColumn("x", F.expr(X_EXPR))
          .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
          .select("resource_id", *flat_cols, "version_id", "source_last_updated", "record_hash",
                  "load_date", "extraction_timestamp", "api_url_or_params", "bronze_loaded_at")
          .withColumn("valid_from", F.coalesce("source_last_updated", "extraction_timestamp"))
          .withColumn("valid_to", F.lit(None).cast("timestamp"))
          .withColumn("is_current", F.lit(True))
          .withColumn("silver_loaded_at", F.current_timestamp())
          .withColumn("pipeline_run_id", F.lit(PIPELINE_RUN_ID)))

# 3) Create the SCD2 history table the first time (empty, same columns)
if not spark.catalog.tableExists(HIST_TABLE):
    staged.limit(0).write.format("delta").saveAsTable(HIST_TABLE)

# 4) SCD2: process each daily load in date order
inserted, expired = 0, 0
load_dates = [r["load_date"] for r in staged.select("load_date").distinct().orderBy("load_date").collect()]
for d in load_dates:
    staged.filter(F.col("load_date") == F.lit(d)).createOrReplaceTempView("scd_day")
    changes = spark.sql(f"""
        SELECT s.* FROM scd_day s
        LEFT JOIN {HIST_TABLE} h ON h.resource_id = s.resource_id AND h.is_current = true
        WHERE h.resource_id IS NULL OR h.record_hash <> s.record_hash""")
    changes.createOrReplaceTempView("scd_changes")
    n = changes.count()
    res = spark.sql(f"""
        MERGE INTO {HIST_TABLE} h
        USING scd_changes c
        ON h.resource_id = c.resource_id AND h.is_current = true
        WHEN MATCHED THEN UPDATE SET h.is_current = false, h.valid_to = c.valid_from""").collect()[0]
    expired += int(res["num_updated_rows"])
    spark.table("scd_day").createOrReplaceTempView("scd_day2")
    spark.sql(f"""
        INSERT INTO {HIST_TABLE}
        SELECT s.* FROM scd_day2 s
        LEFT JOIN {HIST_TABLE} h ON h.resource_id = s.resource_id AND h.is_current = true
        WHERE h.resource_id IS NULL""")
    inserted += n
    print(f"load_date {d}: {n} new/changed records, {int(res['num_updated_rows'])} old versions expired")

# 5) Remember what was processed, so re-runs don't redo it
if new_wm is not None:
    spark.createDataFrame([(RESOURCE, new_wm, now_utc())],
        "resource_type string, last_bronze_loaded_at timestamp, updated_at timestamp").createOrReplaceTempView("wm_src")
    spark.sql(f"""MERGE INTO {WM_TABLE} t USING wm_src s ON t.resource_type = s.resource_type
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# 6) Current-version view (one row per record = deduplicated Silver table)
spark.sql(f"""CREATE OR REPLACE VIEW {CURRENT_VIEW} AS
              SELECT * EXCEPT (valid_to, is_current) FROM {HIST_TABLE} WHERE is_current = true""")

# 7) Log the step
spark.createDataFrame([(PIPELINE_RUN_ID, f"silver_{RESOURCE}", "silver", RESOURCE, started_at, now_utc(),
                        None, inserted, "SUCCESS", f"inserted {inserted}, expired {expired}")],
                      schema=spark.table(tbl("meta", "pipeline_run_log")).schema) \
     .write.mode("append").saveAsTable(tbl("meta", "pipeline_run_log"))
print(f"{RESOURCE}: inserted {inserted} versions, expired {expired} old versions")

# COMMAND ----------

display(spark.sql(f"""
SELECT COUNT(*) AS history_rows, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows,
       COUNT(DISTINCT resource_id) AS distinct_ids, COUNT(*) - COUNT(DISTINCT resource_id) AS older_versions_kept
FROM {HIST_TABLE}"""))
display(spark.table(CURRENT_VIEW).limit(5))