-- Remove any rows of one staged file before (re)loading it, so a reload never
-- duplicates rows and a partial load is replaced in full.
DELETE FROM {{TARGET_TABLE}} WHERE SRC_FILE_NM = %(src_file_nm)s;
