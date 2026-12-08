# FHIR XML Data Ingestion & Analytics (Medallion Lakehouse on Databricks)

This project repeats the FHIR ingestion assignment using the **XML** format instead of JSON. It pulls four FHIR R4 resources (Patient, Encounter, Observation, Condition) from the public HAPI FHIR test server (`https://hapi.fhir.org/baseR4`, `_format=xml`) and organises them into Raw, Bronze, Silver and Gold layers. Every row keeps metadata about the API call that produced it, changed records keep their history (SCD Type 2), and a Databricks Job runs the loading steps in the required order.

I used **Databricks** instead of Microsoft Fabric. The assignment allows Databricks free tier, and Fabric was not available to me. The mapping from Fabric to Databricks is at the end of this file.

---

## 1. Architecture

![Architecture](architecture_xml.png)

1. **Extraction** (`extract/fhir_extract_xml_colab.py`) calls the API one day at a time using `_lastUpdated`, follows the `next` link inside each XML bundle, retries on errors, and saves every response exactly as received, plus a log of every call.
2. **Raw** is a Unity Catalog Volume holding those XML files, in one folder per resource and per load date.
3. **Bronze** turns each file into Delta tables, one row per FHIR record, with the original XML kept as text.
4. **Silver** reads values out of the XML with XPath, removes duplicates and keeps a full SCD Type 2 history.
5. **Gold** is a set of views for reporting.

Everything is in the Unity Catalog catalog `workspace`:

| Layer | Where | What is in it |
|---|---|---|
| Raw | Volume `fhirx_raw.api_responses` | XML responses as received |
| Bronze | `fhirx_bronze.patient`, `encounter`, `observation`, `condition` | Original XML plus metadata (Delta) |
| Silver | `fhirx_silver.<resource>_history` and `fhirx_silver.<resource>` | All versions, and a view with the current version only |
| Gold | `fhirx_gold.*` | Reporting views |
| Metadata | `fhirx_meta.api_call_log`, `pipeline_run_log`, `scd2_watermark` | Audit of API calls, pipeline steps and Silver progress |

---

## 2. Repository structure

```
README.md
architecture_xml.png, pipeline_xml.png, data_model_xml.png
extract/
  fhir_extract_xml_colab.py   API extraction (XML, day windows, pagination, retries, call manifest)
notebooks/
  00_config.py                every setting and two helper functions (nothing hardcoded elsewhere)
  01_setup.py                 creates schemas, the Raw volume and the log tables
  02_land_raw.py              unzips the extract into the Raw volume, loads api_call_log
  03_bronze_load.py           XML to Bronze Delta, one resource per run
  04_silver_build.py          XPath flatten, clean, deduplicate, SCD Type 2
  05_gold_views.py            creates the Gold views
  06_run_all.py               helper for manual runs (Bronze, Silver, Gold) and checks
  07_create_job.py            creates the Databricks Job with the Databricks SDK
pipeline/
  job_definition.json         exported definition of the Job
screenshots/                  evidence for each requirement
```

---

## 3. How the layers work

### Raw
```
/Volumes/workspace/fhirx_raw/api_responses/
  <Resource>/load_date=<YYYY-MM-DD>/run_id=<extraction run>/page_0001.xml
  _manifest/api_call_log_<run>.jsonl
  _archive/<timestamp>_fhir_raw_export_xml.zip
```
Each resource is requested one day at a time with `_lastUpdated=ge<day>&_lastUpdated=lt<next day>`, 100 records per page, up to 5 pages. The extractor reads the `next` link from each XML bundle (`<link><relation value="next"/><url value="..."/></link>`). Files are written byte for byte as the server returned them.

### Bronze (`03_bronze_load`)
Each page is read as one whole file, split into one row per record with Python's XML parser, and appended to a Delta table. Besides the original XML (`resource_xml`), every row gets:

| Column | Meaning |
|---|---|
| `extraction_timestamp` | when the API was called |
| `api_url_or_params` | the exact URL, including query parameters |
| `raw_saved_at` | when the file was saved in Raw |
| `raw_file_path`, `load_date`, `page_number`, `source_run_id` | which Raw file the row came from |
| `record_hash` | SHA-256 of the XML, used to detect changes |
| `bronze_loaded_at`, `pipeline_run_id` | when and in which pipeline run it was loaded |

Files already loaded are skipped, so running Bronze twice adds 0 rows. Warning entries from the server (`OperationOutcome`) are filtered out.

### Silver (`04_silver_build`)
- **Cleaning:** rows without an id are dropped. The default XML namespace is removed, so XPath expressions are short. Values are read with `xpath_string` and cast with `try_cast`, so a bad value becomes NULL instead of stopping the job.
- **Deduplication:** within one daily load, only the latest copy of a record is kept.
- **SCD Type 2:** daily loads are processed in date order. A record is new if it has no current row, and changed if its `record_hash` differs from the current row. For a changed record, the old row gets `is_current = false` and a `valid_to`, and the new version is inserted as current.
- **Progress tracking:** `scd2_watermark` remembers the last Bronze load already processed per resource.
- `fhirx_silver.<resource>` is a view over the history table showing only current rows.

| Resource | Silver columns taken from the XML |
|---|---|
| Patient | gender, birth_date, family_name, given_name, is_active, is_deceased, city, state, country |
| Encounter | status, class_code, encounter_type, patient_id, period_start, period_end, reason |
| Observation | status, category, obs_code, obs_name, patient_id, encounter_id, effective_at, value_numeric, value_unit, value_text |
| Condition | clinical_status, verification_status, condition_code, condition_name, patient_id, encounter_id, onset_at, recorded_at |

History tables also have `valid_from`, `valid_to`, `is_current`, `silver_loaded_at` and `pipeline_run_id`.

### Gold (`05_gold_views`)
| View | What it shows |
|---|---|
| `dim_patient` | one row per patient with name, age, age group and location |
| `fact_encounter` | one row per encounter with duration and the patient's gender and age group |
| `fact_observation` | one row per observation with value, unit and patient attributes |
| `fact_condition` | one row per diagnosis |
| `vw_patient_demographics` | patients by gender and age group |
| `vw_encounters_by_status` | encounters, patients and average duration by status and class |
| `vw_top_conditions` | most frequent conditions |
| `vw_observation_stats` | count, average, min and max per observation type |
| `vw_ingestion_audit` | API calls, records received and timestamps per resource and day |

The summary views also carry `latest_extraction_timestamp`, so the metadata is visible in reports.

### How the Gold tables relate

![Data model](data_model_xml.png)

Keys come from the FHIR references (`subject.reference = Patient/<id>`, `encounter.reference = Encounter/<id>`). The fact views use LEFT JOINs to `dim_patient`, and `patient_in_dataset` shows whether the referenced patient was part of the extracted days.

Every row can be traced back: Gold, then Silver (`resource_id`, `valid_from`), then Bronze (`raw_file_path`, `record_hash`), then the Raw file, then `api_call_log` (`api_url_or_params`, `api_called_at`, `saved_at`).

---

## 4. Pipeline

![Pipeline](pipeline_xml.png)

The Databricks Job `fhir_xml_medallion_pipeline` is created by `07_create_job` and exported to `pipeline/job_definition.json`. It has ten tasks, each waiting for the one before it: land the raw files, load Bronze for Patient, Encounter, Observation and Condition in that order, build Silver in the same order, then create the Gold views.

- The order comes from `RESOURCES` in `00_config`, not from the tasks themselves.
- Every task receives the Job's run id as `pipeline_run_id`, so `pipeline_run_log` shows which run did what.
- Every step is safe to re-run, because it only processes files and records it has not seen.

**What the Job does not do:** the API calls themselves are not part of the Job (see Limitations, point 1). The Job starts from the files that the extraction step has delivered.

---

## 5. How to run

1. Run `01_setup` once.
2. Run `extract/fhir_extract_xml_colab.py` in Google Colab (settings at the top: `START_DATE`, `DAYS_BACK`, `PAGE_SIZE`, `MAX_PAGES_PER_WINDOW`). It creates `fhir_raw_export_xml.zip`.
3. Upload the zip to the volume `workspace.fhirx_raw.api_responses`.
4. Run the Job `fhir_xml_medallion_pipeline` (create it first with `07_create_job`), or run `02_land_raw` and then `06_run_all`.

All names and settings live in `00_config`.

---

## 6. Results of my run

Days loaded: 2026-12-03 and 2026-12-04, 100 records per page, at most 5 pages per resource and day.

**TODO (fill in from your own run, then delete this line):**

| Resource | API pages | Records received | Bronze rows | Silver current rows |
|---|---|---|---|---|
| Patient | 10| 1000| 1000| 1000|
| Encounter |7 |656 | 656| 582|
| Observation | 10| 988|988 |988 |
| Condition | 7| 645|645 |645 |

- Running the Bronze and Silver loads a second time added 0 rows: **TODO confirm**.
- The Job ran all 10 tasks successfully: **TODO add the run time**.
- **TODO:** one or two sentences about something that went wrong or surprised you, and how you fixed it.

---

## 7. Requirements checklist

| Requirement in the assignment | Where it is met |
|---|---|
| Databricks or Fabric | Databricks (free tier is allowed) |
| Git repository | this repository |
| Patient, Encounter, Observation, Condition | `RESOURCES` in `00_config`, all layers |
| 2-3 days incrementally, with pagination | `extract/fhir_extract_xml_colab.py`, `api_call_log`, `vw_ingestion_audit` |
| XML response stored as received | Raw volume, `page_NNNN.xml` |
| Delta tables in Bronze | `03_bronze_load` |
| `extraction_timestamp`, `api_url_or_params` | Bronze columns, carried to Silver |
| Track when the API was called and when data was saved | `api_called_at`, `saved_at` in `api_call_log`; `pipeline_run_log` |
| SCD Type 2 | `04_silver_build`, `*_history` tables |
| Raw bucketed by date, folder per object | `<Resource>/load_date=.../` |
| Silver: clean and deduplicate | `04_silver_build` |
| Gold: reporting views | `05_gold_views` |
| Pipeline in order Patient, Encounter, Observation, Condition, with transformation, metadata logging and loading | Job `fhir_xml_medallion_pipeline` and `pipeline/job_definition.json` |
| Metadata and versioning on tables | metadata columns, `valid_from`/`valid_to`/`is_current`, run logs |
| Modular, no hardcoding | `00_config`, parameterised notebooks |
| Documentation of pipeline and table relationships | this file and the three diagrams |
| Optional: Power BI report | not done |

---

## 8. Limitations

1. **The API extraction does not run inside Databricks.** From my Databricks workspace, `hapi.fhir.org` could not be reached (DNS lookup failed), because outbound internet is restricted. I ran the extraction script in Google Colab and uploaded its output. Everything after that runs in Databricks.
2. **The 2-3 days are daily windows fetched in one run.** The extractor does not store a "last synced" time between runs.
3. **Page cap.** At most 5 pages of 100 records per resource per day, to stay within free compute limits.
4. **SCD Type 2 on real data.** SCD2 only creates history if a record really changes between loads. **TODO: say whether you saw a real change, or how you tested it.**
5. **Partial referential coverage.** Resources are extracted by update date, so many encounters, observations and conditions refer to patients that were not in the extract (`patient_in_dataset = false`).
6. **Test data.** The HAPI server holds public test data that changes constantly, so counts differ between runs.
7. **XML parsing choice.** Bronze splits bundles with Python's XML parser inside a Spark function, and Silver reads values with XPath after removing the default namespace. This is simple and readable, but it would be slow for very large volumes.
8. The Job refers to notebooks by workspace path (`/Users/<user>/fhir_assignment_xml/`), so the path must be changed to run it in another workspace.

## 9. Fabric to Databricks mapping

| In the assignment (Fabric) | What I used (Databricks) | Note |
|---|---|---|
| Lakehouse Files | Unity Catalog Volume | file storage by path |
| Lakehouse Tables | Unity Catalog Delta tables | equivalent |
| Spark notebooks | Databricks notebooks (PySpark and SQL, serverless) | equivalent |
| Dataflow Gen2 | PySpark and XPath in `04_silver_build` | the assignment allows Spark for Silver |
| Warehouse views | SQL views in `fhirx_gold` | equivalent |
| Fabric Data Pipeline | Databricks Job | same task chaining and parameters |
