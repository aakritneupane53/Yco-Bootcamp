-- Stamp the Airflow run id on the SUCCESS control rows of the processed files.
UPDATE {{SILVER_LOAD_CONTROL}}
SET AIRFLOW_RUN_ID = %(run_id)s
WHERE SOURCE_TABLE = %(source_table)s AND TARGET_TABLE = %(silver_table)s
  AND LOAD_STATUS = 'SUCCESS'
  AND ARRAY_CONTAINS(SRC_FILE_NM::VARIANT, PARSE_JSON(%(file_names_json)s));
