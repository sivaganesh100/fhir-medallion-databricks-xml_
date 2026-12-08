# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "")
PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or ("manual_" + uuid.uuid4().hex[:8])
started_at = now_utc()

S = lambda n: tbl("silver", n)
G = lambda n: tbl("gold", n)

# (view name, SQL) - created in this order because later views use earlier ones
GOLD_VIEWS = [
("dim_patient", f"""
SELECT p.resource_id AS patient_id,
       concat_ws(' ', p.given_name, p.family_name) AS full_name,
       p.gender, p.birth_date,
       CAST(floor(datediff(current_date(), p.birth_date) / 365.25) AS INT) AS age_years,
       CASE WHEN p.birth_date IS NULL THEN 'Unknown'
            WHEN datediff(current_date(), p.birth_date) / 365.25 < 18 THEN '0-17'
            WHEN datediff(current_date(), p.birth_date) / 365.25 < 40 THEN '18-39'
            WHEN datediff(current_date(), p.birth_date) / 365.25 < 65 THEN '40-64'
            ELSE '65+' END AS age_group,
       p.city, p.state, p.country, p.is_active, p.is_deceased,
       p.source_last_updated, p.extraction_timestamp
FROM {S('patient')} p"""),

("fact_encounter", f"""
SELECT e.resource_id AS encounter_id, e.patient_id, e.status, e.class_code, e.encounter_type, e.reason,
       e.period_start, e.period_end, CAST(e.period_start AS DATE) AS encounter_date,
       ROUND((unix_timestamp(e.period_end) - unix_timestamp(e.period_start)) / 3600.0, 2) AS duration_hours,
       d.gender, d.age_group, (d.patient_id IS NOT NULL) AS patient_in_dataset,
       e.extraction_timestamp
FROM {S('encounter')} e LEFT JOIN {G('dim_patient')} d ON e.patient_id = d.patient_id"""),

("fact_observation", f"""
SELECT o.resource_id AS observation_id, o.patient_id, o.encounter_id, o.status, o.category,
       o.obs_code, o.obs_name, o.effective_at, CAST(o.effective_at AS DATE) AS effective_date,
       o.value_numeric, o.value_unit, o.value_text,
       d.gender, d.age_group, (d.patient_id IS NOT NULL) AS patient_in_dataset,
       o.extraction_timestamp
FROM {S('observation')} o LEFT JOIN {G('dim_patient')} d ON o.patient_id = d.patient_id"""),

("fact_condition", f"""
SELECT c.resource_id AS condition_id, c.patient_id, c.encounter_id, c.clinical_status, c.verification_status,
       c.condition_code, c.condition_name, c.onset_at, c.recorded_at,
       d.gender, d.age_group, (d.patient_id IS NOT NULL) AS patient_in_dataset,
       c.extraction_timestamp
FROM {S('condition')} c LEFT JOIN {G('dim_patient')} d ON c.patient_id = d.patient_id"""),

("vw_patient_demographics", f"""
SELECT coalesce(gender, 'unknown') AS gender, age_group, COUNT(*) AS patients,
       MAX(extraction_timestamp) AS latest_extraction_timestamp
FROM {G('dim_patient')} GROUP BY ALL"""),

("vw_encounters_by_status", f"""
SELECT coalesce(status, 'unknown') AS status, coalesce(class_code, 'unknown') AS class_code,
       COUNT(*) AS encounters, COUNT(DISTINCT patient_id) AS patients,
       ROUND(AVG(duration_hours), 2) AS avg_duration_hours,
       MAX(extraction_timestamp) AS latest_extraction_timestamp
FROM {G('fact_encounter')} GROUP BY ALL"""),

("vw_top_conditions", f"""
SELECT coalesce(condition_name, 'Unknown') AS condition_name,
       COUNT(*) AS condition_records, COUNT(DISTINCT patient_id) AS patients,
       MAX(extraction_timestamp) AS latest_extraction_timestamp
FROM {G('fact_condition')} GROUP BY ALL"""),

("vw_observation_stats", f"""
SELECT coalesce(obs_name, 'Unknown') AS obs_name, value_unit,
       COUNT(*) AS observations, COUNT(value_numeric) AS numeric_values,
       ROUND(AVG(value_numeric), 2) AS avg_value, MIN(value_numeric) AS min_value, MAX(value_numeric) AS max_value,
       MAX(extraction_timestamp) AS latest_extraction_timestamp
FROM {G('fact_observation')} GROUP BY ALL"""),

("vw_ingestion_audit", f"""
SELECT resource_type, window_start AS load_date, COUNT(*) AS api_calls,
       SUM(records_in_page) AS records_received,
       SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_calls,
       MIN(api_called_at) AS first_api_call, MAX(saved_at) AS last_saved
FROM {tbl('meta', 'api_call_log')} GROUP BY ALL"""),
]

for name, sql in GOLD_VIEWS:
    spark.sql(f"CREATE OR REPLACE VIEW {G(name)} AS {sql}")
    print("view ready:", G(name))

spark.createDataFrame([(PIPELINE_RUN_ID, "gold_views", "gold", "ALL", started_at, now_utc(),
                        None, len(GOLD_VIEWS), "SUCCESS", f"created {len(GOLD_VIEWS)} gold views")],
                      schema=spark.table(tbl("meta", "pipeline_run_log")).schema) \
     .write.mode("append").saveAsTable(tbl("meta", "pipeline_run_log"))

# COMMAND ----------

# Silver check
parts = [f"""SELECT '{r}' AS resource, COUNT(*) AS history_rows,
                    SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows,
                    COUNT(DISTINCT resource_id) AS distinct_ids,
                    COUNT(*) - COUNT(DISTINCT resource_id) AS older_versions_kept
             FROM {tbl('silver', r.lower() + '_history')}""" for r in RESOURCES]
display(spark.sql(" UNION ALL ".join(parts)))

# Gold check: row count of every view
counts = [(name, spark.table(G(name)).count()) for name, _ in GOLD_VIEWS]
display(spark.createDataFrame(counts, "gold_view string, rows long"))

# A sample report
display(spark.sql(f"SELECT * FROM {G('vw_top_conditions')} ORDER BY condition_records DESC LIMIT 10"))