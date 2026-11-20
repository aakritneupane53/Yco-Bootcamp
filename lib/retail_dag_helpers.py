"""Helpers for dags/retail_stg_ingestion.py.

Every SQL statement the DAG runs lives in a file under sql/. This module
only loads those files, fills them in and runs them:

* ``{{NAME}}`` placeholders are object names (tables, stage, columns). They
  come from retail_ingestion_config.py or from the caller, never from data.
* ``%(name)s`` placeholders are values, bound by the Snowflake connector.
* Multi-statement scripts (Silver/TGT loads, reconciliation) read the backfill
  window from session variables set by sql/control/set_run_window.sql.
"""

import csv
import hashlib
import json
import re
from contextlib import contextmanager
from datetime import date, timedelta
from zoneinfo import ZoneInfo
from io import StringIO
from pathlib import Path

from retail_ingestion_config import (
    BUSINESS_TIMEZONE,
    DATABASE,
    WAREHOUSE,
    BRONZE_SCHEMA,
    STAGE,
    FILE_FORMAT,
    INGESTION_LOG,
    SILVER_LOAD_CONTROL,
    TGT_LOAD_CONTROL,
    SNOWFLAKE_CONN_ID,
    SOURCE_CONFIG,
    SQL_ROOT,
    PROOF_DIR,
    CALENDAR_SEED_FILE,
    MAX_BACKFILL_DAYS,
)

SQL_IDENTIFIERS = {
    "DATABASE": DATABASE,
    "WAREHOUSE": WAREHOUSE,
    "STAGE": STAGE,
    "FILE_FORMAT": FILE_FORMAT,
    "INGESTION_LOG": INGESTION_LOG,
    "SILVER_LOAD_CONTROL": SILVER_LOAD_CONTROL,
    "TGT_LOAD_CONTROL": TGT_LOAD_CONTROL,
    "CALENDAR_SEED_FILE": CALENDAR_SEED_FILE,
}
OPEN_WINDOW = {"start_date": "1900-01-01", "end_date": "9999-12-31", "bounded": False}
FILE_DATE = re.compile(r"_([0-9]{8})\.csv$", re.IGNORECASE)
PLACEHOLDER = re.compile(r"\{\{([A-Z_]+)\}\}")


# --------------------------------------------------
# SQL files
# --------------------------------------------------

def render_sql(relative_path, **identifiers):
    """Read sql/<relative_path> and fill its {{NAME}} placeholders."""
    path = Path(SQL_ROOT) / relative_path
    if not path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")
    values = {**SQL_IDENTIFIERS, **identifiers}

    def fill(match):
        name = match.group(1)
        if name not in values:
            raise KeyError(f"{relative_path}: no value for {{{{{name}}}}}")
        return str(values[name])

    text = PLACEHOLDER.sub(fill, path.read_text(encoding="utf-8"))
    if not text.strip():
        raise ValueError(f"SQL file is empty: {path}")
    return text


def strip_leading_comments(sql_text):
    """Drop the header comment lines of a SQL file.

    The Snowflake connector recognises PUT/GET file transfers only when the
    statement text starts with the command; a leading comment makes the server
    reject the PUT ("Unsupported feature 'unsupported_requested_format'").
    """
    lines = sql_text.splitlines()
    while lines and (not lines[0].strip() or lines[0].lstrip().startswith("--")):
        lines.pop(0)
    return "\n".join(lines)


def query(cursor, relative_path, params=None, **identifiers):
    """Run a single-statement SQL file with bound values; return its rows."""
    cursor.execute(strip_leading_comments(render_sql(relative_path, **identifiers)), params)
    return cursor.fetchall() if cursor.description else []


def run_script(conn, relative_path, **identifiers):
    """Run every statement of a SQL file.

    Returns (rows_affected, columns, rows) where columns/rows belong to the
    last statement that returned a result set.
    """
    sql_text = render_sql(relative_path, **identifiers)
    rows_affected, columns, rows, statements = 0, [], [], 0
    for statement in conn.execute_stream(StringIO(sql_text), remove_comments=True):
        statements += 1
        try:
            if statement.description:
                columns = [column[0] for column in statement.description]
                rows = statement.fetchall()
            if statement.rowcount and statement.rowcount > 0:
                rows_affected += statement.rowcount
        finally:
            statement.close()
    if statements == 0:
        raise RuntimeError(f"No executable SQL statements found in {relative_path}")
    print(f"{relative_path}: {statements} statement(s), rows affected={rows_affected}")
    return rows_affected, columns, rows


@contextmanager
def snowflake_cursor():
    """Open a Snowflake connection on the pipeline warehouse; yield (conn, cursor)."""
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    conn = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID).get_conn()
    cursor = conn.cursor()
    try:
        query(cursor, "control/use_warehouse.sql")
        yield conn, cursor
    finally:
        cursor.close()
        conn.close()


# --------------------------------------------------
# Backfill window (business dates)
# --------------------------------------------------

def resolve_window(params):
    """Business-date window from the DAG params.

    No dates -> open window (every file, normal incremental run).
    start_date + end_date -> only files whose YYYYMMDD date is in the range.
    """
    start, end = (params or {}).get("start_date"), (params or {}).get("end_date")
    if not start and not end:
        return dict(OPEN_WINDOW)
    if not start or not end:
        raise ValueError("Backfill needs both start_date and end_date (YYYY-MM-DD).")
    start_dt, end_dt = date.fromisoformat(str(start)), date.fromisoformat(str(end))
    if start_dt > end_dt:
        raise ValueError(f"start_date {start_dt} is after end_date {end_dt}.")
    if (end_dt - start_dt).days + 1 > MAX_BACKFILL_DAYS:
        raise ValueError(f"Backfill window is limited to {MAX_BACKFILL_DAYS} days.")
    return {"start_date": start_dt.isoformat(), "end_date": end_dt.isoformat(), "bounded": True}


def resolve_run_window(params, run_id, run_type=None, logical_date=None):
    """Business-date window of one DAG run.

    Explicit start_date/end_date params always win. A scheduled run or a run
    created by Airflow's own Backfill that has no dates loads exactly one
    business date: its logical date in BUSINESS_TIMEZONE (the DAG uses a
    data-interval timetable, so the 00:00 run on day D+1 has logical date D). A manual run without
    dates is the open window (every file).
    """
    params = dict(params or {})
    kind = str(getattr(run_type, "value", run_type) or "").lower()
    one_day = kind in ("backfill", "scheduled") or str(run_id).startswith(("backfill__", "scheduled__"))
    if one_day and logical_date is not None and not params.get("start_date") and not params.get("end_date"):
        if hasattr(logical_date, "astimezone"):
            day = logical_date.astimezone(ZoneInfo(BUSINESS_TIMEZONE)).date().isoformat()
        else:
            day = str(logical_date)[:10]
        params.update(start_date=day, end_date=day)
    return resolve_window(params)


def window_dates(window):
    start, end = date.fromisoformat(window["start_date"]), date.fromisoformat(window["end_date"])
    return [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]


def file_business_date(filename):
    match = FILE_DATE.search(filename)
    if not match:
        return None
    try:
        return date(int(match.group(1)[:4]), int(match.group(1)[4:6]), int(match.group(1)[6:])).isoformat()
    except ValueError:
        return None


def in_window(filename, window):
    business_date = file_business_date(filename)
    if business_date is None:
        return not window["bounded"]
    return window["start_date"] <= business_date <= window["end_date"]


def set_session_window(cursor, run_id, window):
    query(cursor, "control/set_run_window.sql", {
        "run_id": run_id[:250], "start_date": window["start_date"], "end_date": window["end_date"],
    })


def missing_feed_dates(stable_files, window, delivered_dates=None):
    """Feeds without a stable file: per date for a bounded window, else per feed.

    delivered_dates (bounded windows): only these dates are checked. A date
    with no file at all for any feed was not delivered and is not waited for;
    a date with some feeds but not all is an incomplete delivery and is.
    """
    missing = []
    days = [d for d in window_dates(window) if delivered_dates is None or d in delivered_dates] \
        if window["bounded"] else []
    for config in SOURCE_CONFIG:
        dates = {file_business_date(name) for name in stable_files.get(config["table"], [])}
        if window["bounded"]:
            missing += [f"{config['table']}@{day}" for day in days if day not in dates]
        elif not dates:
            missing.append(config["table"])
    return missing


# --------------------------------------------------
# Files
# --------------------------------------------------

def identify_file(filename):
    """Return the source configuration whose pattern matches a CSV filename."""
    for config in SOURCE_CONFIG:
        if re.fullmatch(config["pattern"], filename, flags=re.IGNORECASE):
            return config
    return None


def bronze_table(config):
    return f"{DATABASE}.{BRONZE_SCHEMA}.{config['table']}"


def calculate_file_identity(file_path):
    """SHA-256, MD5 and size of a file; fails if the file changes while read."""
    path = Path(file_path)
    stat_before = path.stat()
    sha256, md5, byte_count = hashlib.sha256(), hashlib.md5(), 0
    with path.open("rb") as source_file:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            sha256.update(chunk)
            md5.update(chunk)
            byte_count += len(chunk)
    stat_after = path.stat()
    if (
        stat_before.st_size != stat_after.st_size
        or stat_before.st_mtime_ns != stat_after.st_mtime_ns
        or byte_count != stat_after.st_size
    ):
        raise RuntimeError(f"File changed while its checksum was being calculated: {path.name}")
    return {"sha256": sha256.hexdigest(), "md5": md5.hexdigest(), "size_bytes": byte_count}


def count_csv_data_rows(file_path):
    """Data rows of a CSV (header excluded), as the Bronze COPY will see them."""
    with Path(file_path).open(newline="", encoding="utf-8-sig") as handle:
        rows = [row for row in csv.reader(handle) if row]
    return max(len(rows) - 1, 0)


# --------------------------------------------------
# Bronze
# --------------------------------------------------

def already_ingested(cursor, config, filename, identity):
    """True if this exact file (name + SHA-256) was loaded before.

    Older log rows have no checksum; for those the staged copy is compared by
    size and MD5, and the checksum is backfilled when it matches.
    """
    keys = {"file_name": filename, "target_table": bronze_table(config), "sha256": identity["sha256"]}
    same_checksum, legacy_rows = query(cursor, "bronze/01_check_already_ingested.sql", keys)[0]
    if int(same_checksum or 0) > 0:
        return True
    if int(legacy_rows or 0) == 0:
        return False
    try:
        staged = query(cursor, "bronze/02_list_staged_file.sql", STAGE_PATH=f"{config['folder']}/{filename}")
    except Exception as list_error:
        print(f"Could not inspect legacy stage object for {filename}: {list_error}")
        return False
    for name, size, md5, *_ in staged:  # LIST columns: name, size, md5, last_modified
        if str(name).endswith(filename) and int(size) == identity["size_bytes"] \
                and str(md5 or "").lower() == identity["md5"]:
            query(cursor, "bronze/03_backfill_legacy_checksum.sql", {**keys, "size_bytes": identity["size_bytes"]})
            print(f"Legacy file is unchanged; checksum backfilled and skipped: {filename}")
            return True
    return False


def log_ingestion(cursor, filename, target_table, status, run_id, error=None, identity=None,
                  stage_file_path=None, source_rows=None, loaded_rows=None):
    query(cursor, "bronze/08_log_ingestion.sql", {
        "file_name": filename,
        "target_table": target_table,
        "status": status,
        "error_message": error,
        "sha256": identity["sha256"] if identity else None,
        "size_bytes": identity["size_bytes"] if identity else None,
        "business_date": file_business_date(filename),
        "stage_file_path": stage_file_path,
        "source_row_cnt": source_rows,
        "loaded_row_cnt": loaded_rows,
        "run_id": run_id[:250],
    })


def copy_loaded_rows(copy_results):
    """Rows loaded according to COPY INTO output; None if no file was processed."""
    loaded = [row for row in copy_results
              if len(row) > 3 and str(row[1]).upper() in {"LOADED", "PARTIALLY_LOADED"}]
    return sum(int(row[3] or 0) for row in loaded) if loaded else None


# --------------------------------------------------
# Silver
# --------------------------------------------------

def silver_keys(config):
    return {"source_table": config["table"], "silver_table": config["silver_table"]}


def pending_silver_files(cursor, config, window, reprocess):
    rows = query(cursor, "silver/01_pending_files.sql", {
        **silver_keys(config), "start_date": window["start_date"], "end_date": window["end_date"],
        "reprocess": bool(reprocess),
    }, BRONZE_TABLE=bronze_table(config))
    return [row[0] for row in rows]


def tag_silver_run(cursor, config, file_names, run_id):
    query(cursor, "silver/08_tag_control_run_id.sql",
          {**silver_keys(config), "run_id": run_id, "file_names_json": json.dumps(file_names)})


def record_silver_failure(cursor, config, file_names, run_id, error_message):
    for file_name in file_names:
        query(cursor, "silver/09_record_failure.sql", {
            **silver_keys(config), "file_name": file_name, "run_id": run_id,
            "error_message": str(error_message)[:4000],
        }, BRONZE_TABLE=bronze_table(config))


def silver_audit_rows(cursor, config, file_names):
    rows = query(cursor, "silver/10_audit_files.sql",
                 {**silver_keys(config), "file_names_json": json.dumps(file_names)},
                 BRONZE_TABLE=bronze_table(config))
    return {row[0]: row for row in rows}


def audit_silver_file(bronze_rows, control_row):
    """Problems found for one file's latest Silver control row."""
    load_status, rows_read, rows_loaded, rows_quarantined, completed_ts, error_message = control_row
    problems = []
    if load_status != "SUCCESS":
        problems.append(f"latest LOAD_STATUS is {load_status!r}, not SUCCESS")
    if completed_ts is None:
        problems.append("COMPLETED_TS is NULL")
    if error_message:
        problems.append(f"ERROR_MESSAGE={error_message}")
    if rows_read is None or int(rows_read) != int(bronze_rows):
        problems.append(f"ROWS_READ={rows_read} does not match Bronze lineage row count={bronze_rows}")
    loaded, quarantined, read_count = int(rows_loaded or 0), int(rows_quarantined or 0), int(rows_read or 0)
    if loaded < 0 or quarantined < 0:
        problems.append("negative audit row counts")
    if loaded + quarantined > read_count:
        problems.append("ROWS_LOADED + ROWS_QUARANTINED exceeds ROWS_READ")
    return problems


# --------------------------------------------------
# TGT / reconciliation
# --------------------------------------------------

def check_validation_rows(rows, label="TGT validation"):
    """Validation SQL returns (CHECK_NAME, VIOLATION_COUNT, DETAILS) rows."""
    failures = []
    for row in rows:
        if row is None or len(row) < 2:
            continue
        check_name = str(row[0])
        try:
            violation_count = int(row[1] or 0)
        except (TypeError, ValueError) as exc:
            raise RuntimeError(f"Invalid violation count for check '{check_name}': {row[1]!r}") from exc
        details = str(row[2]).strip() if len(row) >= 3 and row[2] is not None else ""
        print(f"{label}: {check_name}={violation_count}" + (f" | {details}" if details else ""))
        if violation_count > 0:
            failures.append(f"{check_name}={violation_count}" + (f"; {details}" if details else ""))
    if failures:
        raise RuntimeError(f"{label} failed: " + "; ".join(failures))


def run_controlled_sql(relative_path, target_object, run_id, task_id, validate=False, window=None):
    """Run one TGT/MARTS/reconciliation script and record it in TGT_LOAD_CONTROL."""
    control = {"run_id": run_id[:250], "task_id": task_id[:250]}
    with snowflake_cursor() as (conn, cursor):
        query(cursor, "control/tgt_control_start.sql",
              {**control, "target_object": target_object, "sql_file": relative_path})
        try:
            if window is not None:
                set_session_window(cursor, run_id, window)
            rows_affected, _, rows = run_script(conn, relative_path)
            if validate:
                check_validation_rows(rows, label=target_object)
            query(cursor, "control/tgt_control_finish.sql",
                  {**control, "status": "SUCCESS", "rows_affected": rows_affected, "error_message": None})
        except Exception as exc:
            query(cursor, "control/tgt_control_finish.sql",
                  {**control, "status": "FAILED", "rows_affected": 0, "error_message": str(exc)[:4000]})
            raise
    return {"file": relative_path, "target": target_object, "status": "SUCCESS", "rows_affected": rows_affected}


PROOF_QUERIES = (
    "proof_01_recon_result",
    "proof_02_ingestion_log",
    "proof_03_silver_control",
    "proof_04_rejections",
    "proof_05_store_scd2",
    "proof_06_rerun_history",
)


def export_proof(run_id, window):
    """Write the backfill / reconciliation proof as CSV files and a summary.

    Folder: PROOF_DIR/<start>_<end>__<run id>/ (or all_dates__<run id>).
    """
    label = f"{window['start_date']}_{window['end_date']}" if window["bounded"] else "all_dates"
    folder = Path(PROOF_DIR) / f"{label}__{re.sub(r'[^A-Za-z0-9_.-]+', '_', run_id)}"
    folder.mkdir(parents=True, exist_ok=True)

    summary = {}
    with snowflake_cursor() as (_, cursor):
        set_session_window(cursor, run_id, window)
        for name in PROOF_QUERIES:
            rows = query(cursor, f"reconciliation/{name}.sql")
            columns = [column[0] for column in cursor.description]
            with (folder / f"{name}.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                writer.writerow(columns)
                writer.writerows(rows)
            summary[name] = (columns, rows)

    columns, recon_rows = summary["proof_01_recon_result"]
    group_i, status_i = columns.index("CHECK_GROUP"), columns.index("STATUS")
    counts = {}
    for row in recon_rows:
        group = counts.setdefault(row[group_i], {"PASS": 0, "FAIL": 0, "INFO": 0})
        group[row[status_i]] = group.get(row[status_i], 0) + 1

    lines = [
        f"# Pipeline proof: {label}",
        "",
        f"- Airflow run id: `{run_id}`",
        f"- Business-date window: {window['start_date']} .. {window['end_date']}"
        + ("" if window["bounded"] else " (no backfill window: all files)"),
        "",
        "| Check group | PASS | FAIL | INFO |",
        "|---|---:|---:|---:|",
    ]
    lines += [f"| {g} | {c['PASS']} | {c['FAIL']} | {c['INFO']} |" for g, c in sorted(counts.items())]
    lines += ["", "Files:", ""] + [f"- `{name}.csv`" for name in PROOF_QUERIES]
    (folder / "SUMMARY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Proof written to {folder}")
    return str(folder)
