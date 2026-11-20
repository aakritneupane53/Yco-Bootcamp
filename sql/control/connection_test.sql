-- Connectivity smoke test (task test_snowflake_connection and the
-- snowflake_connection_check DAG). Column 5 must be the active warehouse.
SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(),
       CURRENT_SCHEMA(), CURRENT_WAREHOUSE(), CURRENT_VERSION();
