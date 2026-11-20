# Pipeline proof: 2026-11-12_2026-11-14

- Airflow run id: `manual__2026-11-25T11:08:50.005767+00:00`
- Business-date window: 2026-11-12 .. 2026-11-14

| Check group | PASS | FAIL | INFO |
|---|---:|---:|---:|
| BRONZE_TO_SILVER | 18 | 0 | 0 |
| DEFECTS | 0 | 0 | 9 |
| FEED_COMPLETENESS | 18 | 0 | 0 |
| RERUN_MATCH | 1 | 0 | 0 |
| SILVER_TO_GOLD | 19 | 0 | 0 |
| SOURCE_TO_BRONZE | 18 | 0 | 0 |

Files:

- `proof_01_recon_result.csv`
- `proof_02_ingestion_log.csv`
- `proof_03_silver_control.csv`
- `proof_04_rejections.csv`
- `proof_05_store_scd2.csv`
- `proof_06_rerun_history.csv`
