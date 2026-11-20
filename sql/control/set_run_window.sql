-- Session variables read by the Silver load scripts and the reconciliation
-- scripts. Without a backfill window the DAG binds 1900-01-01 .. 9999-12-31,
-- so every file is in scope (normal incremental behaviour).
-- To run a Silver script by hand in a worksheet, run a SET like this first:
--   SET (RUN_ID, BACKFILL_START_DT, BACKFILL_END_DT) = ('manual', '2026-11-10', '2026-11-12');
SET (RUN_ID, BACKFILL_START_DT, BACKFILL_END_DT) = (%(run_id)s, %(start_date)s, %(end_date)s);
