# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest: download raw CSVs into the landing Volume
# MAGIC
# MAGIC Downloads every table of the TracingInsights/RaceData repo and stores it as
# MAGIC `/Volumes/workspace/f1_landing/raw/<table>/snapshot_date=<today>/<table>.csv`.
# MAGIC
# MAGIC * Old snapshots are never overwritten, so any run can be reprocessed later.
# MAGIC * A file whose MD5 hash equals the latest stored snapshot is skipped, so re-running is cheap and idempotent.
# MAGIC
# MAGIC **One-time setup** (run once in a SQL cell):
# MAGIC ```sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.f1_landing;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.f1_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.f1_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.f1_gold;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.f1_landing.raw;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.f1_landing.checkpoints;
# MAGIC ```

# COMMAND ----------

import requests, hashlib, os
from datetime import date

BASE_URL = "https://raw.githubusercontent.com/TracingInsights/RaceData/main/data"
VOLUME   = "/Volumes/workspace/f1_landing/raw"
TODAY    = date.today().isoformat()

TABLES = [
    "circuits", "constructors", "drivers", "seasons", "status", "races",
    "results", "sprint_results", "qualifying", "lap_times", "pit_stops",
    "driver_standings", "constructor_standings", "constructor_results",
    "red_flags", "safety_cars", "virtual_safety_cars",
    "fatal_accidents_drivers", "fatal_accidents_marshalls",
]

# COMMAND ----------

def latest_snapshot_hash(table):
    """Fingerprint (MD5) of the newest file we already have for this table, or None."""
    folder = f"{VOLUME}/{table}"
    if not os.path.exists(folder):
        return None
    snapshots = sorted(d for d in os.listdir(folder) if d.startswith("snapshot_date="))
    if not snapshots:
        return None
    with open(f"{folder}/{snapshots[-1]}/{table}.csv", "rb") as f:
        return hashlib.md5(f.read()).hexdigest()

summary = []
for table in TABLES:
    resp = requests.get(f"{BASE_URL}/{table}.csv", timeout=120)
    resp.raise_for_status()                      # stop loudly if a download fails
    new_hash = hashlib.md5(resp.content).hexdigest()

    if new_hash == latest_snapshot_hash(table):
        summary.append((table, "unchanged", len(resp.content)))
        continue

    target = f"{VOLUME}/{table}/snapshot_date={TODAY}"
    os.makedirs(target, exist_ok=True)
    with open(f"{target}/{table}.csv", "wb") as f:
        f.write(resp.content)
    summary.append((table, "written", len(resp.content)))

display(spark.createDataFrame(summary, "table string, status string, bytes long"))
