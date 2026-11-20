-- Close one TGT/MARTS task row with SUCCESS or FAILED.
UPDATE {{TGT_LOAD_CONTROL}}
SET LOAD_STATUS = %(status)s, COMPLETED_TS = CURRENT_TIMESTAMP(),
    ROWS_AFFECTED = %(rows_affected)s, ERROR_MESSAGE = %(error_message)s,
    UPDATE_TS = CURRENT_TIMESTAMP()
WHERE AIRFLOW_RUN_ID = %(run_id)s AND TASK_ID = %(task_id)s;
