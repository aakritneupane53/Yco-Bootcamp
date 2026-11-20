"""Retail medallion pipeline: CSV -> Bronze (STG) -> Silver (TMP) -> TGT -> MARTS.

All SQL is in sql/**; the tasks only choose which file to run and with which
values (helpers in lib/retail_dag_helpers.py).

Backfill by business date: trigger with params start_date / end_date
(YYYY-MM-DD), or use Airflow's Backfill (one run per day; each run without
dates loads its logical date's business date). Only files whose name date is in that range are sensed,
ingested and loaded to Silver; reconciliation is scoped to those dates and a
proof folder is written to /opt/airflow/proof.

Every run is idempotent and self-healing for its window, whether the data is
already present, partly present or missing: Bronze reloads a file whose rows
are missing or incomplete (delete + COPY FORCE), Silver reprocesses every file
in the window (reprocess_silver, default true; MERGE), and TGT/MARTS are
rebuilt from Silver on every run.
"""

import sys
import time
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import dag, task, get_current_context, Param, PokeReturnValue
from airflow.timetables.interval import CronDataIntervalTimetable

sys.path.append("/opt/airflow/lib")

from retail_ingestion_config import BUSINESS_TIMEZONE, DATA_DIR, SOURCE_CONFIG, WAREHOUSE  # noqa: E402
from retail_dag_helpers import (  # noqa: E402
    already_ingested, audit_silver_file, bronze_table, calculate_file_identity,
    copy_loaded_rows, count_csv_data_rows, export_proof, file_business_date,
    identify_file, in_window, log_ingestion, missing_feed_dates, pending_silver_files, window_dates,
    query, record_silver_failure, resolve_run_window, run_controlled_sql, run_script,
    set_session_window, silver_audit_rows, snowflake_cursor, tag_silver_run,
)

CONFIG_BY_TABLE = {item["table"]: item for item in SOURCE_CONFIG}
FILE_STABILITY_SECONDS = 30


def run_window(context):
    """Params start_date/end_date, else (scheduled and Backfill runs) the run's logical date."""
    return resolve_run_window(context["params"], context["run_id"],
                              getattr(context.get("dag_run"), "run_type", None), context.get("logical_date"))


def run_info():
    """(run_id, task_id, business-date window, reprocess flag) of the running task."""
    context = get_current_context()
    return (context["run_id"], context["ti"].task_id, run_window(context),
            bool(context["params"].get("reprocess_silver")))


@dag(
    dag_id="retail_stg_ingestion",
    description=(
        "Run the complete retail pipeline: CSV to Bronze, Silver transformations, "
        "TGT dimensions and facts, monthly mart, and reconciliation"
    ),
    # Daily at 00:00 Nepal time (BUSINESS_TIMEZONE). Data-interval timetable: the run at 00:00 on day D+1 has
    # logical date D, and (like an Airflow Backfill run) loads only business date D.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=BUSINESS_TIMEZONE),
    start_date=pendulum.datetime(2026, 1, 1, tz=BUSINESS_TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data_engineering", "retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "start_date": Param(None, type=["null", "string"], format="date",
                            description="Backfill: first business date (YYYY-MM-DD). Empty = all files."),
        "end_date": Param(None, type=["null", "string"], format="date",
                          description="Backfill: last business date (YYYY-MM-DD)."),
        "reprocess_silver": Param(True, type="boolean",
                                  description="Rerun the Silver load for every file in the window, also already "
                                              "processed ones (idempotent MERGE; refills missing Silver rows). "
                                              "Untick to load only new files."),
    },
    tags=["retail", "snowflake", "sensors", "dynamic-mapping", "bronze", "silver", "tgt", "marts"],
)
def retail_stg_ingestion():

    # ------------------------------------------------------------------
    # Bronze
    # ------------------------------------------------------------------

    @task
    def test_snowflake_connection():
        print(f"Business-date window for this run: {run_window(get_current_context())}")  # fails fast on bad params
        with snowflake_cursor() as (_, cursor):
            rows = query(cursor, "control/connection_test.sql")
        if not rows or rows[0][4] is None:
            raise RuntimeError(f"Snowflake connection test failed or warehouse {WAREHOUSE} is not active.")
        print(f"Snowflake connection successful: {rows[0]}")

    @task
    def prepare_ingestion_log():
        """Create/upgrade Bronze and Silver objects (idempotent DDL)."""
        with snowflake_cursor() as (conn, _):
            run_script(conn, "bronze/00_bronze_setup.sql")
            run_script(conn, "silver/00_silver_setup.sql")

    @task.sensor(task_id="wait_for_required_files", poke_interval=30, timeout=60 * 60, mode="reschedule")
    def wait_for_required_files():
        """Barrier: a stable file for every feed (and every delivered window date when backfilling).

        A window date with no file for any feed was not delivered: it is
        reported and not waited for. If no date of a bounded window has any
        file (e.g. the nightly run, or a backfill day without data) the barrier
        passes at once with no files: Bronze loads nothing and every later task
        still runs (all idempotent), so the run ends green with nothing skipped.
        """
        _, _, window, _ = run_info()
        data_path = Path(DATA_DIR)
        if not data_path.is_dir():
            print(f"Waiting for data directory: {DATA_DIR}")
            return PokeReturnValue(is_done=False)

        stable, unstable, delivered = {}, [], set()
        for file_path in sorted(data_path.glob("*.csv")):
            config = identify_file(file_path.name)
            if config is None or not in_window(file_path.name, window):
                continue
            delivered.add(file_business_date(file_path.name))
            try:
                stat = file_path.stat()
                age = time.time() - stat.st_mtime
                if stat.st_size <= 0 or age < FILE_STABILITY_SECONDS:
                    unstable.append(f"{file_path.name} (size={stat.st_size}, age={age:.0f}s)")
                    continue
                calculate_file_identity(file_path)  # fails if the file changes while read
            except (FileNotFoundError, RuntimeError) as file_error:
                unstable.append(f"{file_path.name} ({file_error})")
                continue
            stable.setdefault(config["table"], []).append(file_path.name)

        if window["bounded"]:
            not_delivered = [d for d in window_dates(window) if d not in delivered]
            if not delivered:
                print(f"No source files for any date in {window['start_date']}..{window['end_date']}; "
                      "nothing new for Bronze, the rest of the pipeline still runs (idempotent).")
                return PokeReturnValue(is_done=True, xcom_value=[])
            if not_delivered:
                print(f"No files at all for {not_delivered}; these dates are not delivered and are skipped.")
        missing = missing_feed_dates(stable, window, delivered if window["bounded"] else None)
        if missing:
            print(f"Waiting for files. Missing: {missing}. Unstable: {unstable}")
            return PokeReturnValue(is_done=False)
        print(f"File barrier passed for window {window}: {stable}")
        return PokeReturnValue(is_done=True, xcom_value=sorted(n for names in stable.values() for n in names))

    @task
    def discover_files_for_mapping(sensor_file_names):
        file_infos = []
        for filename in sensor_file_names:
            file_path = Path(DATA_DIR) / filename
            if not file_path.is_file():
                raise FileNotFoundError(f"File disappeared after sensor completed: {file_path}")
            file_infos.append({"filename": filename, "file_path": str(file_path),
                               "source_table": identify_file(filename)["table"]})
        print(f"Creating {len(file_infos)} mapped ingestion task(s): {[i['filename'] for i in file_infos]}")
        return file_infos

    @task(task_id="ingest_single_file", retries=1, retry_delay=timedelta(minutes=2))
    def ingest_single_file(file_info):
        """PUT + COPY one CSV into its STG table.

        Skipped only when the same name + SHA-256 was loaded before AND the STG
        table still holds exactly the file's rows; otherwise the file's rows are
        deleted and it is reloaded, so a backfill also repairs missing or
        partial Bronze data. Any failure is logged and then raised (task fails,
        Airflow retries it once, downstream Silver/TGT do not start).
        """
        run_id, _, _, _ = run_info()
        filename, file_path = file_info["filename"], Path(file_info["file_path"])
        config = identify_file(filename)
        target_table = bronze_table(config)
        result = {"filename": filename, "target_table": config["table"]}
        if not file_path.is_file():
            raise FileNotFoundError(f"Local file no longer exists: {file_path}")
        if time.time() - file_path.stat().st_mtime < FILE_STABILITY_SECONDS:
            raise RuntimeError(f"File was modified after the sensor check: {filename}")

        identity = None
        with snowflake_cursor() as (_, cursor):
            try:
                identity = calculate_file_identity(file_path)
                if identity["size_bytes"] == 0:
                    raise ValueError("Empty CSV file detected; ingestion was not attempted.")
                result.update(checksum=identity["sha256"], size_bytes=identity["size_bytes"])
                stage_dir = f"{config['folder']}/{filename.rsplit('.', 1)[0]}/{identity['sha256']}"
                file_rows = {"src_file_nm": f"{stage_dir}/{filename}"}
                source_rows = count_csv_data_rows(file_path)
                if already_ingested(cursor, config, filename, identity):
                    bronze_rows = query(cursor, "bronze/04_count_bronze_file_rows.sql", file_rows,
                                        TARGET_TABLE=target_table)[0][0]
                    if int(bronze_rows) == source_rows:
                        print(f"Already ingested (same name and checksum, {bronze_rows} rows in Bronze): {filename}")
                        return {**result, "status": "ALREADY_INGESTED"}
                    print(f"Repairing {filename}: logged as loaded but Bronze holds {bronze_rows} "
                          f"of {source_rows} rows; reloading.")

                query(cursor, "bronze/05_delete_bronze_file_rows.sql", file_rows, TARGET_TABLE=target_table)
                print(query(cursor, "bronze/06_put_file.sql",
                            {"local_uri": "file://" + str(file_path.resolve())}, STAGE_DIR=stage_dir))
                copy_results = query(
                    cursor, "bronze/07_copy_into_bronze.sql", {"batch_id": run_id[:100]},
                    TARGET_TABLE=target_table, STAGE_DIR=stage_dir, FILE_NAME=filename,
                    TARGET_COLUMNS=", ".join(config["columns"] + ["SRC_FILE_NM", "ROW_NUM", "INGEST_TS", "BATCH_ID"]),
                    SOURCE_COLUMNS=", ".join(f"${i + 1}" for i in range(len(config["columns"]))),
                )
                print(f"COPY results for {filename}: {copy_results}")
                failed = [row for row in copy_results
                          if len(row) > 1 and str(row[1]).upper() in {"LOAD_FAILED", "PARTIALLY_LOADED"}]
                if failed:
                    raise RuntimeError(f"COPY reported failed rows: {failed}")

                log_ingestion(cursor, filename, target_table, "SUCCESS", run_id, identity=identity,
                              stage_file_path=f"{stage_dir}/{filename}", source_rows=source_rows,
                              loaded_rows=copy_loaded_rows(copy_results))
                return {**result, "status": "INGESTED", "source_rows": source_rows}
            except Exception as file_error:
                error_message = str(file_error)[:2000]
                print(f"Failed to ingest {filename}: {error_message}")
                try:
                    log_ingestion(cursor, filename, target_table, "FAILED", run_id, error_message, identity)
                except Exception as log_error:
                    error_message += f" | Could not write failure log: {log_error}"
                # Fail the task so Airflow retries it and Silver never runs on partial Bronze.
                raise RuntimeError(f"Failed to ingest {filename}: {error_message}") from file_error

    # none_failed: with no files the mapped ingestion has zero instances (shown
    # as skipped); the pipeline must still continue.
    @task(trigger_rule="none_failed")
    def summarize_ingestion(mapped_results):
        summary = {"discovered": 0, "ingested": [], "already_ingested": [], "failed": []}
        for item in list(mapped_results or []):  # Airflow supplies a lazy sequence
            summary["discovered"] += 1
            summary[item["status"].lower()].append(item)
        print("Bronze ingestion summary: " + ", ".join(
            f"{key}={len(value) if isinstance(value, list) else value}" for key, value in summary.items()))
        return summary

    # ------------------------------------------------------------------
    # Silver
    # ------------------------------------------------------------------

    @task
    def identify_pending_silver_files(ingestion_summary):
        _, _, window, reprocess = run_info()
        pending = []
        with snowflake_cursor() as (_, cursor):
            for config in SOURCE_CONFIG:  # masters first: POS/inventory/price check against them
                file_names = pending_silver_files(cursor, config, window, reprocess)
                if file_names:
                    pending.append({"source_table": config["table"], "sql_file": config["silver_sql_file"],
                                    "source_file_names": file_names})
                    print(f"{config['table']}: {len(file_names)} file(s) pending Silver: {file_names}")
        return pending

    @task
    def execute_silver_sql_files(pending_sources):
        run_id, _, window, _ = run_info()
        result = {"processed": [], "failed": []}
        with snowflake_cursor() as (conn, cursor):
            set_session_window(cursor, run_id, window)  # read by the Silver scripts
            for source in pending_sources:
                config = CONFIG_BY_TABLE[source["source_table"]]
                try:
                    run_script(conn, f"silver/{source['sql_file']}")
                    tag_silver_run(cursor, config, source["source_file_names"], run_id)
                    result["processed"].append(source)
                except Exception as sql_error:
                    print(f"Silver SQL failed for {source['source_table']}: {sql_error}")
                    record_silver_failure(cursor, config, source["source_file_names"], run_id, sql_error)
                    result["failed"].append({**source, "error": str(sql_error)[:4000]})
        return result

    @task
    def confirm_silver_processing(pending_sources, ingestion_summary, silver_execution_summary):
        errors = []
        with snowflake_cursor() as (_, cursor):
            for source in pending_sources:
                config, file_names = CONFIG_BY_TABLE[source["source_table"]], source["source_file_names"]
                rows = silver_audit_rows(cursor, config, file_names)
                for file_name in file_names:
                    row = rows.get(file_name)
                    problems = ["no Bronze rows found"] if row is None else audit_silver_file(row[1], row[2:])
                    if problems:
                        errors.append(f"{config['table']}/{file_name}: " + "; ".join(problems))
                    else:
                        print(f"AUDIT OK | {file_name} | read={row[3]} loaded={row[4]} quarantined={row[5]}")

        errors += [f"Bronze ingestion failed: {i['filename']}: {i['error']}" for i in ingestion_summary["failed"]]
        errors += [f"Silver SQL failed: {i['source_table']}: {i['error']}" for i in silver_execution_summary["failed"]]
        if errors:
            raise RuntimeError("Bronze-to-Silver pipeline did not complete cleanly:\n" + "\n".join(errors))
        print("Bronze-to-Silver pipeline completed successfully.")

    # ------------------------------------------------------------------
    # TGT / MARTS / reconciliation
    # ------------------------------------------------------------------

    @task(task_id="check_silver_readiness_for_tgt")
    def check_silver_readiness_for_tgt():
        with snowflake_cursor() as (conn, _):
            _, _, rows = run_script(conn, "tgt/00_check_silver_readiness.sql")
        counts = {str(row[0]): int(row[1] or 0) for row in rows}
        print(f"Silver readiness counts before TGT: {counts}")
        empty = [name for name, count in counts.items() if count == 0]
        if empty:
            raise RuntimeError("TGT load blocked because these Silver tables are empty: " + ", ".join(empty))

    @task(task_id="create_tgt_and_marts_objects")
    def create_tgt_and_marts_objects():
        with snowflake_cursor() as (conn, _):
            run_script(conn, "tgt/00_tgt_ddl.sql")

    @task(task_id="run_tgt_sql")
    def run_tgt_sql(sql_file: str, target_object: str, validate: bool = False):
        run_id, task_id, _, _ = run_info()
        return run_controlled_sql(sql_file, target_object, run_id, task_id, validate=validate)

    @task(task_id="reconcile_layers")
    def reconcile_layers():
        """Reconcile CSV -> Bronze -> Silver -> TGT -> MARTS for the window and write the proof."""
        run_id, task_id, window, _ = run_info()
        try:
            run_controlled_sql("reconciliation/01_reconcile_layers.sql", "RECONCILIATION",
                               run_id, task_id, validate=True, window=window)
        finally:
            export_proof(run_id, window)  # proof is written for failed checks too

    def tgt(task_id, sql_file, target_object, validate=False):
        return run_tgt_sql.override(task_id=task_id)(sql_file, target_object, validate)

    # Bronze -> Silver
    connection_test = test_snowflake_connection()
    ingestion_log_ready = prepare_ingestion_log()
    file_sensor = wait_for_required_files()
    mapped_ingestion = ingest_single_file.expand(file_info=discover_files_for_mapping(file_sensor))
    bronze_ingestion = summarize_ingestion(mapped_ingestion)
    pending_files = identify_pending_silver_files(bronze_ingestion)
    silver_execution = execute_silver_sql_files(pending_files)
    silver_audit = confirm_silver_processing(pending_files, bronze_ingestion, silver_execution)
    connection_test >> ingestion_log_ready >> file_sensor

    # The TGT branch starts ONLY after the Silver audit passes.
    tgt_ddl = create_tgt_and_marts_objects()
    silver_audit >> check_silver_readiness_for_tgt() >> tgt_ddl

    country = tgt("load_dim_country", "tgt/01_dim_country.sql", "DIM_COUNTRY")
    category = tgt("load_dim_category", "tgt/03_dim_category.sql", "DIM_CATEGORY")
    brand = tgt("load_dim_brand", "tgt/05_dim_brand.sql", "DIM_BRAND")
    customer = tgt("load_dim_customer", "tgt/06_dim_customer.sql", "DIM_CUSTOMER")
    calendar = tgt("seed_calendar_dimensions", "tgt/07_seed_calendar.sql",
                   "DIM_YEAR/DIM_QUARTER/DIM_MONTH/DIM_WEEK/DIM_DAY", validate=True)
    tgt_ddl >> [country, category, brand, customer, calendar]

    region = tgt("load_dim_region", "tgt/02_dim_region.sql", "DIM_REGION")
    district = tgt("load_dim_district", "tgt/02a_dim_district.sql", "DIM_DISTRICT")
    subcategory = tgt("load_dim_subcategory", "tgt/04_dim_subcategory.sql", "DIM_SUBCATEGORY")
    store = tgt("load_dim_store_scd2", "tgt/08_dim_store.sql", "DIM_STORE")
    item = tgt("load_dim_item_scd2", "tgt/09_dim_item.sql", "DIM_ITEM")
    country >> region >> district >> store
    category >> subcategory >> item
    brand >> item

    input_gate = tgt("validate_tgt_inputs", "tgt/10_validate_tgt_inputs.sql", "TGT_INPUT_QUALITY_GATE", True)
    [store, item, customer, calendar] >> input_gate

    sale = tgt("load_fct_sale", "tgt/11_fct_sale.sql", "FCT_SALE")
    inventory = tgt("load_fct_inventory", "tgt/12_fct_inventory.sql", "FCT_INVENTORY")
    price = tgt("load_fct_price", "tgt/13_fct_price.sql", "FCT_PRICE")
    input_gate >> [sale, inventory, price]

    monthly_agg = tgt("run_marts_sql", "marts/01_agg_product_sales_mon.sql", "AGG_FCT_PRODUCT_SALES_MON")
    sale >> monthly_agg

    result_gate = tgt("validate_tgt_results", "tgt/14_validate_tgt_results.sql", "TGT_POST_LOAD_QUALITY_GATE", True)
    [sale, inventory, price, monthly_agg] >> result_gate >> reconcile_layers()


retail_stg_ingestion()
