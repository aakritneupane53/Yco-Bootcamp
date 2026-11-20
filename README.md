# Retail Data Engineering Pipeline

An end-to-end retail data pipeline built with **Apache Airflow, Snowflake, Docker, Python and SQL**. It loads retail CSV data, cleans it, builds a dimensional warehouse, creates a monthly sales aggregate, and runs data-quality checks.

## 1. Project overview

| Area | Details |
|---|---|
| Business domain | Retail: products, stores, customers, sales, inventory and prices |
| Orchestration | Apache Airflow |
| Data warehouse | Snowflake |
| Runtime | Docker |
| Transformation | SQL files executed by Airflow tasks |
| Main database | `RETAIL_DB` |
| Warehouse | `RETAIL_WH` |
| Airflow connection | `snowflake_default` |
| Main DAG | `retail_stg_ingestion` |
| DAG schedule | Daily at 00:00 Nepal time (`Asia/Kathmandu`, data-interval cron `0 0 * * *`): the run at 00:00 on day D+1 loads business date D. Plus manual triggers and Airflow Backfill (pick dates in Nepal time; a single day can be From = To = that day 00:00) |

## 2. Architecture

```text
Retail CSV files
      |
      v
Bronze: RETAIL_DB.STG
      |
      v
Silver: RETAIL_DB.TMP
      |
      v
Warehouse: RETAIL_DB.TGT
  - Dimensions
  - Facts
      |
      v
Marts: RETAIL_DB.MARTS
  - Monthly product sales aggregate
      |
      v
Reconciliation and validation
```

## 3. Pipeline stages

| Stage | Schema | What it does |
|---|---|---|
| Bronze | `STG` | Loads source CSV files and records file-ingestion details. |
| Silver | `TMP` | Cleans and validates data, removes duplicates, and stores rejected rows. |
| Warehouse | `TGT` | Loads conformed dimensions and business fact tables. |
| Marts | `MARTS` | Builds an aggregate for monthly product sales by store. |
| Reconciliation | SQL checks | Checks key relationships, duplicates, date validity, row counts and aggregate results. |

The Airflow DAG coordinates the stages. Transformation logic is kept in separate SQL files rather than embedded in Python task code.

## 4. Warehouse model

### Dimensions

| Dimension group | Tables |
|---|---|
| Geography and stores | `DIM_COUNTRY`, `DIM_REGION`, `DIM_DISTRICT`, `DIM_STORE` |
| Products | `DIM_CATEGORY`, `DIM_SUBCATEGORY`, `DIM_BRAND`, `DIM_ITEM` |
| Customers | `DIM_CUSTOMER` |
| Calendar | `DIM_YEAR`, `DIM_QUARTER`, `DIM_MONTH`, `DIM_WEEK`, `DIM_DAY` |

`DIM_STORE` and `DIM_ITEM` use **SCD Type 2** to retain tracked attribute history (a store moving to another district opens a new `DIM_STORE` version). The other dimensions use **SCD Type 1** in this design.

The calendar dimensions are seeded from the ISO calendar file `data/calendar/iso_calendar_2026.csv` (ISO `YYYY-MM-DD` dates, ISO weeks and ISO years). They are not derived from fact dates or file names.

### Fact tables

| Fact table | Grain |
|---|---|
| `FCT_SALE` | One row per transaction line (`TRANSACTION_ID` + `LINE_NBR`). |
| `FCT_INVENTORY` | One row per item, store and business date. |
| `FCT_PRICE` | One row per item-store price event and effective period. |

### Aggregate

| Table | Grain |
|---|---|
| `AGG_FCT_PRODUCT_SALES_MON` | One row per item, store and month (`ITEM_KY` + `STORE_KY` + `MONTH_KY`). |

## 5. Main project folders

```text
project-root/
├── dags/retail_stg_ingestion.py   # the pipeline DAG (task wiring only, no SQL)
├── lib/
│   ├── retail_ingestion_config.py # paths, object names, source feed definitions
│   └── retail_dag_helpers.py      # loads, fills and runs the SQL files
├── sql/                           # every SQL statement the DAG runs
│   ├── setup/        # one-time account setup (warehouse, database) - run manually
│   ├── control/      # connection test, backfill window, TGT load-control rows
│   ├── bronze/       # 00 setup DDL, 10-15 per-file ingestion statements
│   ├── silver/       # 00 setup DDL, 01-06 feed loads, 10-13 control/audit queries
│   ├── tgt/          # 00 DDL, dimension and fact loads, quality gates
│   ├── marts/        # monthly aggregate
│   ├── reconciliation/  # layer reconciliation and backfill proof queries
│   ├── checks/       # manual Silver validation, one statement per table
│   └── maintenance/  # one-time data reset - run manually
├── data/             # source CSVs scanned by the DAG; data/calendar/ = ISO calendar seed
└── proof/            # backfill / reconciliation proof written by the DAG
```

Docker mounts `dags/`, `lib/`, `sql/`, `data/` and `proof/` into the Airflow containers.

SQL files use two kinds of placeholders: `{{NAME}}` for object names (filled from `lib/retail_ingestion_config.py`) and `%(name)s` for values (bound by the Snowflake connector). The Silver and reconciliation scripts read the business-date window from the session variables `$RUN_ID`, `$BACKFILL_START_DT` and `$BACKFILL_END_DT`. To run one of them in a worksheet, first run:

```sql
SET (RUN_ID, BACKFILL_START_DT, BACKFILL_END_DT) = ('manual', '1900-01-01', '9999-12-31');
```

## 6. Project setup

**Prerequisites:** Docker Desktop, Docker Compose, a Snowflake account and the project repository.

1. Run `sql/setup/00_account_setup.sql` once in Snowflake. It creates the warehouse and database. The DAG creates every schema and table itself, using `sql/bronze/00_bronze_setup.sql`, `sql/silver/00_silver_setup.sql` and `sql/tgt/00_tgt_ddl.sql`.
2. **Only for an environment that already ran the old data set:** run `sql/maintenance/reset_pipeline_data.sql` once. Bronze still holds older versions of the same file names, such as the store master without districts and the item master with `I999`.
3. Start the services with `docker compose up -d --build`, then check them with `docker compose ps`.
4. In Airflow, create the connection `snowflake_default`:
   - Database: `RETAIL_DB`
   - Warehouse: `RETAIL_WH`
   - Your own account, user and authentication. Do not commit secrets.
5. Confirm `retail_stg_ingestion` shows no import errors. Run `snowflake_connection_check` first if access is in doubt.

## 7. Run the pipeline

The DAG runs once a day at 00:00 Nepal time (`Asia/Kathmandu`) and loads the previous business date, or when you trigger it. Give `start_date` and `end_date` to load only those business dates; a manual trigger with no dates puts every CSV in `data/` in scope:

1. The sensor waits until each of the six feeds has a stable file.
2. New files are ingested.
3. Pending files are loaded to Silver.
4. TGT and MARTS are recomputed.
5. The quality gates run.
6. `reconcile_layers` writes its checks and the proof folder.

## 8. Backfill by business date

The business date is the `YYYYMMDD` in each file name, for example `pos_sales_20261111.csv`. Trigger the DAG with a window:

```bash
docker compose exec airflow-scheduler airflow dags trigger retail_stg_ingestion \
  --conf '{"start_date": "2026-11-10", "end_date": "2026-11-12"}'
```

In the UI, use **Trigger DAG** and fill in `start_date` and `end_date`.

Airflow's built-in **Backfill** also works: it creates one run per day in the range, and each run (with no dates of its own) loads only the files of its logical date, for example `backfill__2026-11-12…` loads the `…_20261112.csv` files. Set its **Max active runs** to 1, because every run rebuilds the TGT tables. Each day gets its own proof folder. For a window:

- The sensor waits for a file of **every feed for every delivered date** in the window. A date with no file for any feed is not delivered: it is reported and skipped (reconciliation shows it as INFO). If no date of the window has any file, the sensor passes at once with no files instead of waiting an hour: Bronze loads nothing (the mapped `ingest_single_file` has zero instances, which Airflow shows as skipped) and every other task still runs and succeeds (Silver re-merge, TGT/MARTS recompute, reconciliation; all idempotent). This also covers the nightly run when no files arrived. A date with only some feeds is an incomplete delivery and is waited for (timeout 1 h).
- Only those files are ingested and loaded to Silver. Every Silver script filters Bronze on the file date.
- TGT is recomputed from Silver. Reconciliation is limited to the window's dates.
- The longest window is 31 days (`MAX_BACKFILL_DAYS`).

`reprocess_silver` (default `true`) reruns the Silver load for every file of the window, including files already processed. Silver `MERGE`s, so this is idempotent and refills missing Silver rows. Untick it to load only new files.

**Backfill proof.** Every run writes `proof/<start>_<end>__<run id>/` (`all_dates__<run id>` without a window). It contains:

| File | Shows |
|---|---|
| `SUMMARY.md` | PASS / FAIL / INFO count per reconciliation group |
| `proof_01_recon_result.csv` | every reconciliation check with source value, target value and difference |
| `proof_02_ingestion_log.csv` | each window file with checksum, `SUCCESS_LOADS`, CSV rows and loaded rows |
| `proof_03_silver_control.csv` | latest Silver control row per file: read / loaded / quarantined |
| `proof_04_rejections.csv` | every quarantined row with reject code and reason |
| `proof_05_store_scd2.csv` | `DIM_STORE` versions with district (anomaly E) |
| `proof_06_rerun_history.csv` | every run of this window, its input fingerprint and its rerun comparison |

To attach a proof:

1. Run the window once.
2. Run it again (any trigger; `reprocess_silver` is on by default).
3. Attach both proof folders. The second one's `RERUN_MATCH` row is `PASS`.

## 9. Idempotency and self-healing

Every run, including each Airflow Backfill run, gives the same result whether the window's data is already loaded, partly loaded or missing in any layer.

| Layer | Why a rerun does not duplicate data, and how missing data is refilled |
|---|---|
| Bronze | A file is skipped only when the same file name **and** SHA-256 are already `SUCCESS` in `STG.STG_INGESTION_LOG` **and** the STG table still holds exactly the CSV's row count for that staged file. Otherwise its rows are deleted and it is reloaded (`PUT`, then `COPY INTO ... FORCE = TRUE`), so missing or partial Bronze rows are repaired without duplicates. Each file is staged under `<feed>/<stem>/<sha256>/`. |
| Silver | Every file of the window is reprocessed (`reprocess_silver`, default `true`), so deleted Silver rows come back. `MERGE` on the source key (`SRC_FILE_NM` + `ROW_NUM` for masters, transaction line for POS, business date + item + store for snapshots). Rejections `MERGE` on the same key. |
| TGT / MARTS | Full recompute from Silver on every run with `MERGE` on business keys; facts and the mart also delete rows Silver no longer produces, and missing rows are re-inserted. SCD2 versions are keyed on business key + `EFF_FROM_DT`. |
| Calendar | `TRUNCATE` + `COPY` of the seed file, then `MERGE` on the natural keys. |
| Reconciliation | Rerunning the task replaces its own run's rows. `RERUN_MATCH` compares per-date metrics with the previous attempt (also of the same run id, e.g. a Backfill with "All runs" or a cleared task) of the same window that had the same input fingerprint (a hash of the staged file paths, which include each SHA-256). |

## 10. Reconciliation and quality gates

- `validate_tgt_inputs` and `validate_tgt_results` fail the DAG on any non-zero check. They cover duplicate grains, unresolved keys, SCD2 date ranges, overlaps and gaps, and district changes without a new store version.
- `reconcile_layers` (`sql/reconciliation/01_reconcile_layers.sql`) writes `TGT.RECON_RESULT` and `TGT.RECON_SNAPSHOT` and fails the DAG on any `FAIL` row:

| Group | Check |
|---|---|
| `SOURCE_TO_BRONZE` | Data rows counted in the CSV = rows `COPY` loaded = rows in the STG table, per file |
| `FEED_COMPLETENESS` | Backfill window only: every feed has a file for every date |
| `BRONZE_TO_SILVER` | Bronze rows = Silver rows + open rejected rows, per file (no row is silently dropped) |
| `SILVER_TO_GOLD` | Per date: sale rows, sales amount, quantity, inventory rows and value, price coverage. Per month: `FCT_SALE` = mart sales amount |
| `DEFECTS` | INFO only: rejected rows by feed and reject code; stores whose district changed |
| `RERUN_MATCH` | Same input as an earlier run of the window ⇒ identical metrics |

## 11. Planted data anomalies

| # | Anomaly | Where | Expected handling |
|---|---|---|---|
| A | Two rows with a null item id | `pos_sales_20261111.csv`, `TX20261111031` and `TX20261111032` | `REJ_POS_SALES`, `MISSING_ITEM_ID` |
| B | Negative sales quantity | `pos_sales_20261110.csv`, `TX_BAD_NEG_QTY` (qty -2) | `REJ_POS_SALES`, `NON_POSITIVE_SOLD_QTY` |
| C | Sale of an item missing from the item master | `pos_sales_20261110.csv`, `TX_BAD_ITEM` (`I999`) | `REJ_POS_SALES`, `UNKNOWN_ITEM_ID` |
| D | Duplicate transaction line | `pos_sales_20261110.csv`, `TX20261110001` line 1 twice | First copy loaded, second goes to `REJ_POS_SALES` as `DUPLICATE_TRANSACTION_LINE` |
| E | Store changes district | `S005` is `DST01` Kathmandu until `store_master_20261111.csv`, and `DST02` Lalitpur from `store_master_20261112.csv` | New `DIM_STORE` version from 2026-11-12 |

Other quarantined rows in the sample data:

- Unknown store `S999` and unknown customer `C999` in POS
- An invalid business date
- A non-numeric sales amount
- `TX_BAD_MATH` in `pos_sales_20261114.csv`: sales amount 1 where quantity x price - discount = 1,040 (`SALES_AMT_MISMATCH`)
- `I999` in inventory and price
- Negative inventory quantity
- Negative selling price
- A duplicate store row (`S003`) and a duplicate customer row (`C004`)
- A customer with a null id

`item_master_20261112 copy.csv` does not match any feed pattern and is ignored.

**SCD2 events on 2026-11-15** (`store_master_20261115.csv`, `item_master_20261115.csv`). Each event closes the current version (`EFF_TO_DT` = 2026-11-14, `CURR_FLG` = false) and inserts a new one from 2026-11-15 to 9999-12-31:

| Dimension | Key | Change |
|---|---|---|
| `DIM_STORE` | `S002` | Store type `SUPERMARKET` -> `HYPERMARKET` |
| `DIM_STORE` | `S004` | Renamed to `Bhaktapur Durbar Mart` |
| `DIM_STORE` | `S005` | Type `EXPRESS` -> `SUPERMARKET` (third version, after the district move on 11-12) |
| `DIM_STORE` | `S006` | Closed: `ACTIVE_FLG` 1 -> 0 (no sales, price or inventory from 11-15) |
| `DIM_ITEM` | `I003` | Renamed to `Potato Chips 120g` |
| `DIM_ITEM` | `I010` | Brand `BR05` -> `BR07` Himalayan Java |
| `DIM_ITEM` | `I012` | Subcategory `SUB01` -> `SUB07` Pulses & Lentils |
| `DIM_ITEM` | `I016` | Discontinued: `ACTIVE_FLG` 1 -> 0 |

New on 11-15: stores `S007` and `S008` (districts `DST06`, `DST07`, region `REG04`), items `I017`-`I022`, customers `C031`-`C045`. `DIM_CUSTOMER` is SCD1, so the customer changes (`C003` tier, `C009` city, `C020` inactive) overwrite in place.
