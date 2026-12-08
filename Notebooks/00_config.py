# Databricks notebook source
# 00_config - shared settings for the whole XML project.
# Every other notebook loads this with:  %run ./00_config
# Change values HERE only; no other notebook hardcodes names.

import json, uuid
import datetime as dt

# ---- Storage (Unity Catalog) ----
CATALOG = "workspace"
SCHEMAS = {
    "raw":    "fhirx_raw",      # Raw layer: XML files exactly as the API returned them (in a Volume)
    "bronze": "fhirx_bronze",   # Bronze: XML converted to Delta tables + metadata
    "silver": "fhirx_silver",   # Silver: cleaned, flattened, deduplicated, SCD2 history
    "gold":   "fhirx_gold",     # Gold: reporting views
    "meta":   "fhirx_meta",     # Logs: API calls and pipeline runs
}
RAW_VOLUME = "api_responses"
RAW_ROOT = f"/Volumes/{CATALOG}/{SCHEMAS['raw']}/{RAW_VOLUME}"
RAW_ZIP_NAME = "fhir_raw_export_xml.zip"

# ---- Source API ----
FHIR_BASE_URL = "https://hapi.fhir.org/baseR4"
RESOURCES = ["Patient", "Encounter", "Observation", "Condition"]  # orchestration order from the assignment
PAGE_SIZE = 100
MAX_PAGES_PER_WINDOW = 5
REQUEST_TIMEOUT_SECONDS = 60

# ---- Helper functions ----
def tbl(layer: str, name: str) -> str:
    """Full 3-part table name, e.g. tbl('bronze','patient') -> workspace.fhirx_bronze.patient"""
    return f"{CATALOG}.{SCHEMAS[layer]}.{name}"

def now_utc():
    return dt.datetime.now(dt.timezone.utc)

print("Config loaded | catalog:", CATALOG, "| raw root:", RAW_ROOT)

# COMMAND ----------

