-- One row per load attempt. SOURCE_ROW_CNT is counted from the local file and
-- LOADED_ROW_CNT comes from the COPY result; reconciliation compares both with
-- the rows actually present in the Bronze table.
INSERT INTO {{INGESTION_LOG}} (
    FILE_NAME, TARGET_TABLE, LOAD_STATUS, LOAD_TS, ERROR_MESSAGE,
    FILE_CHECKSUM, FILE_SIZE_BYTES, BUSINESS_DATE, STAGE_FILE_PATH,
    SOURCE_ROW_CNT, LOADED_ROW_CNT, RUN_ID
)
SELECT
    %(file_name)s, %(target_table)s, %(status)s, CURRENT_TIMESTAMP(), %(error_message)s,
    %(sha256)s, %(size_bytes)s, TRY_TO_DATE(%(business_date)s), %(stage_file_path)s,
    %(source_row_cnt)s, %(loaded_row_cnt)s, %(run_id)s;
