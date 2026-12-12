# F1 Lakehouse on Databricks Free Edition

An end-to-end data engineering project built on **Databricks Free Edition**: it downloads 75+ years of Formula 1 data, cleans it through a bronze / silver / gold (medallion) pipeline, checks it with an automated data-quality gate, serves it in a dashboard, and refreshes itself on a schedule.

I built it to learn Databricks. Everything runs on serverless compute with no cost.

![Dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    A["GitHub CSVs<br/>TracingInsights/RaceData"] -->|"01 download + hash check"| B[("Unity Catalog Volume<br/>raw/table/snapshot_date")]
    B -->|"02 Auto Loader"| C["Bronze<br/>all strings + lineage"]
    C -->|"03 clean, type, de-duplicate"| D["Silver<br/>typed tables"]
    D -->|"04 quality gate"| E{"errors?"}
    E -->|no| F["Gold<br/>star schema + summaries"]
    E -->|yes| G["Job fails<br/>gold keeps last good data"]
    F --> H["AI/BI dashboard"]
```

| Layer | Schema | What it holds |
|---|---|---|
| Landing | `f1_landing` (Volume) | The CSVs exactly as downloaded, one folder per table and snapshot date. Old snapshots are kept. |
| Bronze | `f1_bronze` | Every column as a string, plus `_source_file`, `_snapshot_date`, `_ingested_at`. Loaded incrementally with Auto Loader. |
| Silver | `f1_silver` | Latest snapshot, typed, `snake_case`, NULLs fixed, duplicates removed, events linked to races. |
| Gold | `f1_gold` | `dim_driver`, `dim_constructor`, `dim_race`, `fact_results`, plus season stats, pit-stop summary, race pace and champions. |

## Repository layout

```
notebooks/
  01_ingest_landing.py   download CSVs into the Volume (idempotent, MD5 hash check)
  02_bronze.py           Auto Loader: files -> Delta tables
  03_silver.py           cleaning and typing
  04_quality.py          data-quality checks; fails the job on errors
  05_gold.py             star schema and analytics tables
docs/dashboard.png
```

## How to run it

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Import the five notebooks into a workspace folder (Workspace -> Import, or sync this repo as a Git folder).
3. Run the setup SQL from the first cell of `01_ingest_landing.py` once (creates the schemas and Volumes in the `workspace` catalog).
4. Run the notebooks in order: `01` to `05`.
5. Create a Job (Jobs & Pipelines) with five notebook tasks chained in that order, on **Serverless** compute. Add a weekly trigger (Monday morning): races end on Sunday and the source repo updates within hours of the end of a race.
6. Build the dashboard on the gold tables (datasets are plain `SELECT` queries on `f1_gold`).

## Data quirks found and fixed

These are the findings I'm proudest of, because none of them throws an error: they just produce wrong numbers if you ignore them.

| Problem in the source | Fix in silver |
|---|---|
| NULL is written as the two characters `\N` (a MySQL export artifact), so numeric columns load as text | Convert to real NULLs, then `try_cast` to the proper types |
| 1,979 duplicate rows in `lap_times` (1988 and 1989 Brazilian GP), some differing by 1 ms | Keep one row per (race, driver, lap) with a window function |
| 831 pit stops store the duration as `1:02.345` text, 3 have no milliseconds | Parse `m:ss.SSS` into milliseconds as a fallback |
| A few "pit stops" last many minutes (red flags, repairs) and would distort averages | Flag them with `is_long_stop` and exclude them in gold |
| Accident dates look like `6/18/52`; Spark reads the year as 2052 | Explicit century rule: up to 26 means 20xx, otherwise 19xx |
| The event files (safety cars, red flags, VSC) identify races by name text | Join to `race_id`; one race was renamed (2022 Brazilian GP is now the Sao Paulo GP) |
| Two files start with an invisible BOM character, which breaks the first column name | Strip it when renaming columns in bronze |
| The same driver appears twice in one race in the 1950s | Not a bug: drivers shared cars. `result_id`, not (race, driver), is the key |

## Data quality gate

`04_quality.py` runs 49 checks after silver: row-count floors (catches truncated downloads), key uniqueness, required columns, foreign keys between tables, value ranges. Each returns the number of bad rows.

* **error** checks make the notebook raise, so the Job stops and `gold` does not run on bad data.
* **warn** checks cover known quirks (very long laps, shared-drive races, laps with no result) and are reported only.
* Every run is appended to `f1_silver.dq_results`, so quality can be tracked over time.

## What the gold layer answers

* Wins, podiums, pole starts and DNFs per driver and season
* Constructor performance per season
* Pit-lane time per team and season
* Race pace as a percentage gap to the fastest driver, on clean racing laps only
* Official champion of every season, compared to the sum of race points

Sanity check built into the project: Michael Schumacher comes out at 91 wins and 155 podiums, matching his well-known career record.

## Free Edition notes

* Serverless compute only, so no custom clusters; Structured Streaming uses `trigger(availableNow=True)`.
* Outbound internet is limited to a set of trusted domains. `raw.githubusercontent.com` worked in my workspace; if it is blocked in yours, download the CSVs and upload them to the Volume by hand.
* One small SQL warehouse, and a limit on concurrent job tasks. Keep the Job's maximum concurrent runs at 1.

## Possible next steps

* Predict podium finishes from qualifying position and recent form, tracked with MLflow
* Declarative pipeline (Lakeflow) version of bronze to silver
* Run the quality checks as expectations inside a pipeline

## Data source, attribution and license

* Data: [TracingInsights/RaceData](https://github.com/TracingInsights/RaceData), which republishes the Kaggle datasets by jtrotman; recent data comes from the [jolpica-f1](https://github.com/jolpica/jolpica-f1) project.
* That data is licensed **CC BY-NC-SA 4.0** (non-commercial, attribution, share-alike) and subject to the jolpica-f1 Terms of Use. This project is for learning and **non-commercial** use. The data itself is not included in this repository.
* The notebooks in this repository are released under the MIT license (see `LICENSE`). Anything you build from the data stays under the data's own terms.
