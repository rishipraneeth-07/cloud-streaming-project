# Final Project Summary

The repository implements and verifies a local cloud-native batch and streaming platform using Spark, Kafka, MinIO, PostgreSQL, Airflow, Prometheus, and Grafana. Batch CSV processing produces Snappy Parquet and product summaries. Structured Streaming writes valid events and quarantines invalid payloads. PostgreSQL records run, object, conversion, and migration state. Tiering uses trusted original timestamps and verifies size and SHA-256 before source removal.

## Final verification

The final suite rerun passed **74 tests, 0 failed, 0 skipped**. Batch run 76 processed 10 valid orders and produced five summaries. Streaming evidence contains one valid output and one quarantined invalid record; the committed consumer offset was 10 with lag 0. Historical conversion rerun verified and reused two existing Parquet destinations while retaining source CSV objects. Prometheus targets were UP and the Grafana dashboard was captured.

Production tiering preview loaded 43 metadata records: 1 eligible, 17 skipped, 0 migrated. The production policy remains dry-run. Actual hot-to-warm and warm-to-cold migration was demonstrated using two isolated fixtures (89 and 90 bytes); size, SHA-256, and metadata were checked before source removal and COMPLETED audit status. Synthetic age metadata applied only to these fixtures. No existing production object was moved.

See [final_setu_verification.md](final_setu_verification.md) for detailed results, limitations, and submission paths. The final evidence screenshots are in `screenshots/final-demo/`; report diagrams and the final PDF are under `../submission/`.
