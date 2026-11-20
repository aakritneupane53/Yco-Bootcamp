-- Rows of one staged file currently in its STG table (SRC_FILE_NM = stage path).
-- A logged file whose count differs from the CSV is reloaded (self-healing).
SELECT COUNT(*) FROM {{TARGET_TABLE}} WHERE SRC_FILE_NM = %(src_file_nm)s;
