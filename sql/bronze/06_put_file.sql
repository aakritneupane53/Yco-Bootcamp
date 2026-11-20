-- Upload one local CSV to its content-addressed stage folder
-- (<feed folder>/<file stem>/<sha256>/<file name>).
PUT %(local_uri)s @{{STAGE}}/{{STAGE_DIR}}/ AUTO_COMPRESS = FALSE OVERWRITE = TRUE;
