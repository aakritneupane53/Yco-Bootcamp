-- Idempotency key: same FILE_NAME + same SHA-256 already loaded successfully.
-- Column 2 counts legacy SUCCESS rows written before checksums were stored.
SELECT
    COUNT_IF(FILE_CHECKSUM = %(sha256)s) AS SAME_CHECKSUM_ROWS,
    COUNT_IF(FILE_CHECKSUM IS NULL)      AS LEGACY_ROWS
FROM {{INGESTION_LOG}}
WHERE FILE_NAME = %(file_name)s
  AND TARGET_TABLE = %(target_table)s
  AND LOAD_STATUS = 'SUCCESS';
