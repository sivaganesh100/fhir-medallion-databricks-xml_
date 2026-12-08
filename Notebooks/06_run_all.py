# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

run_id = "manual_" + uuid.uuid4().hex[:8]

for r in RESOURCES:                      # Patient, Encounter, Observation, Condition
    print("Bronze load for", r, "...")
    dbutils.notebook.run("./03_bronze_load", 600, {"resource_type": r, "pipeline_run_id": run_id})
for r in RESOURCES:
    print("Silver build for", r, "...")
    dbutils.notebook.run("./04_silver_build", 900, {"resource_type": r, "pipeline_run_id": run_id})
print("Gold views ...")
dbutils.notebook.run("./05_gold_views", 900, {"pipeline_run_id": run_id})
print("done")

display(spark.sql(f"""
SELECT step_name, rows_written, message FROM {tbl('meta', 'pipeline_run_log')}
WHERE run_id = '{run_id}' ORDER BY started_at"""))

# COMMAND ----------

parts = [f"""SELECT '{r}' AS resource,
        (SELECT COUNT(*) FROM {tbl('bronze', r.lower())})                 AS bronze_rows,
        (SELECT COUNT(*) FROM {tbl('silver', r.lower() + '_history')})    AS silver_history_rows,
        (SELECT COUNT(*) FROM {tbl('silver', r.lower())})                 AS silver_current_rows""" for r in RESOURCES]
display(spark.sql(" UNION ALL ".join(parts)))

views = [r["viewName"] for r in spark.sql(f"SHOW VIEWS IN {CATALOG}.{SCHEMAS['gold']}").collect()]
display(spark.createDataFrame([(v, spark.table(f"{CATALOG}.{SCHEMAS['gold']}.{v}").count()) for v in views],
                              "gold_view string, rows long"))

# proof that the XPath columns are really filled in
display(spark.sql(f"""SELECT COUNT(*) AS rows, COUNT(gender) AS with_gender, COUNT(family_name) AS with_name,
                             COUNT(birth_date) AS with_birth_date FROM {tbl('silver', 'patient')}"""))