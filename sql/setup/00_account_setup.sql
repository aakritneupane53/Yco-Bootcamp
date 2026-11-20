-- One-time account setup, run manually by an administrator before the first
-- DAG run. The DAG creates every schema object below the database itself
-- (sql/bronze/00_bronze_setup.sql, sql/silver/00_silver_setup.sql,
-- sql/tgt/00_tgt_ddl.sql), so this is the only SQL file it does not execute.

CREATE WAREHOUSE IF NOT EXISTS RETAIL_WH
WITH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS RETAIL_DB;
