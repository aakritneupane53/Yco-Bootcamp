# Pipeline proof: 2026-11-16_2026-11-16

- Airflow run id: `backfill__2026-11-16T18:15:00+00:00`
- Business-date window: 2026-11-16 .. 2026-11-16

| Check group | PASS | FAIL | INFO |
|---|---:|---:|---:|
| FEED_COMPLETENESS | 0 | 0 | 6 |
| RERUN_MATCH | 0 | 0 | 1 |
| SILVER_TO_GOLD | 1 | 0 | 0 |

Files:

- `proof_01_recon_result.csv`
- `proof_02_ingestion_log.csv`
- `proof_03_silver_control.csv`
- `proof_04_rejections.csv`
- `proof_05_store_scd2.csv`
- `proof_06_rerun_history.csv`
