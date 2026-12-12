# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Data quality gate
# MAGIC
# MAGIC Each check is a SQL query that returns the **number of bad rows** (0 = pass).
# MAGIC * `error` checks stop the pipeline: the notebook raises, so the downstream `gold` task does not run.
# MAGIC * `warn` checks are known quirks of the data: reported, not blocking.
# MAGIC
# MAGIC Every run is appended to `workspace.f1_silver.dq_results`.

# COMMAND ----------

from datetime import datetime

S = "workspace.f1_silver"
checks = []   # (check name, table, severity, SQL that returns the NUMBER OF BAD ROWS)

def check(name, table, severity, sql):
    checks.append((name, table, severity, sql))

def min_rows(table, n):
    check(f"{table}: at least {n:,} rows", table, "error",
          f"SELECT CASE WHEN count(*) >= {n} THEN 0 ELSE 1 END FROM {S}.{table}")

def unique(table, cols):
    c = ", ".join(cols)
    check(f"{table}: unique ({c})", table, "error",
          f"SELECT count(*) FROM (SELECT {c} FROM {S}.{table} GROUP BY {c} HAVING count(*) > 1)")

def not_null(table, col):
    check(f"{table}.{col} not null", table, "error",
          f"SELECT count(*) FROM {S}.{table} WHERE {col} IS NULL")

def fk(table, col, ref, ref_col):
    check(f"{table}.{col} exists in {ref}", table, "error",
          f"SELECT count(*) FROM {S}.{table} t LEFT ANTI JOIN {S}.{ref} r ON t.{col} = r.{ref_col}")

def rule(name, table, severity, bad_condition):
    check(name, table, severity, f"SELECT count(*) FROM {S}.{table} WHERE {bad_condition}")

# ---- volume: did a download come back truncated? ----
for t, n in [("results", 27000), ("lap_times", 850000), ("pit_stops", 20000),
             ("races", 1150), ("qualifying", 11000), ("driver_standings", 35000)]:
    min_rows(t, n)

# ---- keys ----
unique("results", ["result_id"]);        unique("races", ["race_id"])
unique("drivers", ["driver_id"]);        unique("constructors", ["constructor_id"])
unique("circuits", ["circuit_id"]);      unique("status", ["status_id"])
unique("qualifying", ["qualify_id"])
unique("lap_times", ["race_id", "driver_id", "lap"])
unique("pit_stops", ["race_id", "driver_id", "stop"])

# ---- required values ----
for c in ["race_id", "driver_id", "constructor_id", "position_order"]:
    not_null("results", c)
for c in ["year", "date", "circuit_id"]:
    not_null("races", c)
for t in ["red_flags", "safety_cars", "virtual_safety_cars"]:
    not_null(t, "race_id")

# ---- relationships ----
for ref, col in [("races", "race_id"), ("drivers", "driver_id"),
                 ("constructors", "constructor_id"), ("status", "status_id")]:
    fk("results", col, ref, col)
for t in ["lap_times", "pit_stops"]:
    fk(t, "race_id", "races", "race_id"); fk(t, "driver_id", "drivers", "driver_id")
for ref, col in [("races", "race_id"), ("drivers", "driver_id"), ("constructors", "constructor_id")]:
    fk("qualifying", col, ref, col)
fk("races", "circuit_id", "circuits", "circuit_id")
fk("driver_standings", "race_id", "races", "race_id");       fk("driver_standings", "driver_id", "drivers", "driver_id")
fk("constructor_standings", "race_id", "races", "race_id");  fk("constructor_standings", "constructor_id", "constructors", "constructor_id")

# ---- value ranges ----
rule("results: position_order >= 1, points >= 0, grid >= 0", "results", "error",
     "position_order < 1 OR points < 0 OR grid < 0")
rule("races: year between 1950 and next year", "races", "error",
     "year < 1950 OR year > year(current_date()) + 1")
rule("lap_times: milliseconds missing or <= 0", "lap_times", "error",
     "milliseconds IS NULL OR milliseconds <= 0")
rule("pit_stops: duration <= 0", "pit_stops", "error", "duration_ms <= 0")

# ---- warnings: unusual but legitimate in this dataset ----
rule("pit_stops: duration could not be determined", "pit_stops", "warn", "duration_ms IS NULL")
rule("lap_times: lap longer than 10 minutes (red flags etc.)", "lap_times", "warn", "milliseconds > 600000")
check("results: races with more than one P1 row", "results", "warn",
      f"SELECT count(*) FROM (SELECT race_id FROM {S}.results WHERE position = 1 GROUP BY race_id HAVING count(*) <> 1)")
check("lap_times: driver has laps but no result in that race", "lap_times", "warn",
      f"SELECT count(*) FROM {S}.lap_times l LEFT ANTI JOIN {S}.results r "
      f"ON l.race_id = r.race_id AND l.driver_id = r.driver_id")

print(len(checks), "checks defined")

# COMMAND ----------

run_at = datetime.now()
rows = []
for name, table, severity, sql in checks:
    bad = int(spark.sql(sql).first()[0])
    rows.append((run_at, table, name, severity, bad, bad == 0))

results = spark.createDataFrame(
    rows, "run_at timestamp, table_name string, check_name string, severity string, violations long, passed boolean")
results.write.mode("append").saveAsTable(f"{S}.dq_results")      # history of every run

display(results.filter("NOT passed").orderBy("severity", "table_name"))

errors = results.filter("NOT passed AND severity = 'error'").count()
warns  = results.filter("NOT passed AND severity = 'warn'").count()
print(f"{len(rows)} checks | {errors} errors | {warns} warnings")

if errors:
    raise Exception(f"{errors} data quality ERROR(s): do not build gold. See {S}.dq_results")
