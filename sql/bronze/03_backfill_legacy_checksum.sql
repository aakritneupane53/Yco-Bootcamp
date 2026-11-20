-- Store the checksum on legacy log rows once the staged copy is proven identical.
UPDATE {{INGESTION_LOG}}
SET FILE_CHECKSUM = %(sha256)s, FILE_SIZE_BYTES = %(size_bytes)s
WHERE FILE_NAME = %(file_name)s AND TARGET_TABLE = %(target_table)s
  AND LOAD_STATUS = 'SUCCESS' AND FILE_CHECKSUM IS NULL;
