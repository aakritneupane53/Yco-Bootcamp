-- Load one staged CSV into its STG table with lineage columns.
-- SRC_FILE_NM = stage path, ROW_NUM = physical row number in the file.
-- FORCE = TRUE: the file's old rows were just deleted (05_delete_bronze_file_rows.sql),
-- and a reload of an identical, already-loaded file must not be skipped.
COPY INTO {{TARGET_TABLE}} ({{TARGET_COLUMNS}})
FROM (
    SELECT
        {{SOURCE_COLUMNS}},
        METADATA$FILENAME::VARCHAR,
        METADATA$FILE_ROW_NUMBER::NUMBER,
        METADATA$START_SCAN_TIME::TIMESTAMP_NTZ,
        %(batch_id)s
    FROM @{{STAGE}}/{{STAGE_DIR}}/{{FILE_NAME}}
        (FILE_FORMAT => '{{FILE_FORMAT}}')
)
FORCE = TRUE
ON_ERROR = 'ABORT_STATEMENT';
