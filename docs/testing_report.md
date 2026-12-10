# Final Testing and Verification Report

Run date: 2026-11-10 (Asia/Kolkata). For the complete evidence summary, see [final_setu_verification.md](final_setu_verification.md).

## Automated tests

Command: `.venv/bin/python -m pytest -q`

Result: **74 passed, 0 failed, 0 skipped** in 13.36 seconds.

## Compose validation

`docker compose -f <file> config -q` succeeded for Kafka, PostgreSQL, Airflow, monitoring, and Grafana Compose files. `git diff --check` also passed.

## End-to-end checks

- Batch run 76: 10 valid orders, five product summaries, Snappy Parquet uploaded to MinIO hot-data, object sizes checked, and Parquet read-back verified.
- Streaming: one valid event written, one invalid JSON quarantined at partition 0/offset 9, PostgreSQL run SUCCESS with processed=1 and failed=1, committed consumer offset 10, lag 0.
- Historical conversion rerun: two destinations reused after integrity verification; original CSV sources retained.
- Tier preview: 43 metadata records, one eligible, 17 skipped due to unconfirmed or absent original-creation metadata, zero migrated under dry-run.
- Actual migration engine: isolated fixture hot→warm and warm→cold migrations verified by size, SHA-256, metadata, and completed audit before source removal. No production object moved.
- Prometheus scrape targets were UP; exporter, Kafka lag, Grafana, and service availability were checked.

## Known issue

The final streaming Airflow task log endpoint returned HTTP 404 and no attempt log file was available. The task result was independently verified using the DAG state, Kafka offsets, MinIO output/quarantine, and PostgreSQL run metadata.
