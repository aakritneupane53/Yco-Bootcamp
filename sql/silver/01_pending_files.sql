-- Bronze files of one feed that need the Silver load, limited to files whose
-- YYYYMMDD business date is inside the run window:
--   * the latest SILVER_LOAD_CONTROL row is missing or not SUCCESS, or
--   * reprocess = TRUE (backfill rerun of files that were already loaded).
WITH LATEST_CONTROL AS (
    SELECT SRC_FILE_NM, CONTROL_ID, LOAD_STATUS, COMPLETED_TS
    FROM {{SILVER_LOAD_CONTROL}}
    WHERE SOURCE_TABLE = %(source_table)s AND TARGET_TABLE = %(silver_table)s
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY SRC_FILE_NM
        ORDER BY COALESCE(COMPLETED_TS, STARTED_TS) DESC NULLS LAST,
                 STARTED_TS DESC NULLS LAST, CONTROL_ID DESC
    ) = 1
)
SELECT DISTINCT B.SRC_FILE_NM
FROM {{BRONZE_TABLE}} B
LEFT JOIN LATEST_CONTROL L ON L.SRC_FILE_NM = B.SRC_FILE_NM
WHERE B.SRC_FILE_NM IS NOT NULL
  AND TRY_TO_DATE(REGEXP_SUBSTR(B.SRC_FILE_NM, '([0-9]{8})[.]csv$', 1, 1, 'e', 1), 'YYYYMMDD')
      BETWEEN %(start_date)s::DATE AND %(end_date)s::DATE
  AND (
      %(reprocess)s
      OR L.CONTROL_ID IS NULL
      OR L.LOAD_STATUS <> 'SUCCESS'
      OR L.COMPLETED_TS IS NULL
  )
ORDER BY B.SRC_FILE_NM;
