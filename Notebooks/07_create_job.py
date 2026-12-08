# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

import os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()
ME = w.current_user.me().user_name
FOLDER = f"/Users/{ME}/fhir_assignment_xml"
JOB_NAME = "fhir_xml_medallion_pipeline"
RUN_ID_PARAM = "{{job.run_id}}"

def nb_task(key, notebook, params=None, depends_on=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{FOLDER}/{notebook}",
                                        base_parameters=params or {},
                                        source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=depends_on)] if depends_on else None,
        timeout_seconds=1800,
    )

# Build the chain of tasks (order comes from RESOURCES in 00_config - no hardcoding)
tasks = [nb_task("land_raw", "02_land_raw")]
for r in RESOURCES:
    tasks.append(nb_task(f"bronze_{r}", "03_bronze_load",
                         {"resource_type": r, "pipeline_run_id": RUN_ID_PARAM}, tasks[-1].task_key))
for r in RESOURCES:
    tasks.append(nb_task(f"silver_{r}", "04_silver_build",
                         {"resource_type": r, "pipeline_run_id": RUN_ID_PARAM}, tasks[-1].task_key))
tasks.append(nb_task("gold_views", "05_gold_views", {"pipeline_run_id": RUN_ID_PARAM}, tasks[-1].task_key))

# Remove an older copy of the job (makes this cell safe to re-run), then create it
for j in w.jobs.list(name=JOB_NAME):
    w.jobs.delete(job_id=j.job_id)
created = w.jobs.create(name=JOB_NAME, tasks=tasks, max_concurrent_runs=1,
                        tags={"project": "fhir_assignment_xml"})

print(f"Job created: {JOB_NAME} (job id {created.job_id})")
for t in tasks:
    print(f"   {t.task_key:20s} runs after: {t.depends_on[0].task_key if t.depends_on else '(first task)'}")

# Save the job definition as a file (deliverable: pipeline setup)
settings = w.jobs.get(job_id=created.job_id).settings.as_dict()
os.makedirs(f"/Workspace{FOLDER}/pipeline", exist_ok=True)
with open(f"/Workspace{FOLDER}/pipeline/job_definition.json", "w") as f:
    json.dump(settings, f, indent=2)
print(f"Job definition saved to {FOLDER}/pipeline/job_definition.json")