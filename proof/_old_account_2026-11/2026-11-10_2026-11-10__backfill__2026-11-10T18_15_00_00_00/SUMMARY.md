# Pipeline proof: 2026-11-10_2026-11-10

- Airflow run id: `backfill__2026-11-10T18:15:00+00:00`
- Business-date window: 2026-11-10 .. 2026-11-10

| Check group | PASS | FAIL | INFO |
|---|---:|---:|---:|
| BRONZE_TO_SILVER | 6 | 0 | 0 |
| DEFECTS | 0 | 0 | 13 |
| FEED_COMPLETENESS | 6 | 0 | 0 |
| RERUN_MATCH | 1 | 0 | 0 |
| SILVER_TO_GOLD | 7 | 0 | 0 |
| SOURCE_TO_BRONZE | 6 | 0 | 0 |

Files:

- `proof_01_recon_result.csv`
- `proof_02_ingestion_log.csv`
- `proof_03_silver_control.csv`
- `proof_04_rejections.csv`
- `proof_05_store_scd2.csv`
- `proof_06_rerun_history.csv`
