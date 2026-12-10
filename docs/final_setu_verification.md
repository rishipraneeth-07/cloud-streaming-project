# SETU 2026 Final Verification

Run date: 2026-11-10 (Asia/Kolkata)

## Automated and configuration checks

- `.venv/bin/python -m pytest -q`: **74 passed, 0 failed, 0 skipped** (13.36 seconds).
- `docker compose -f <file> config -q` succeeded for `docker-compose.kafka.yml`, `docker-compose.postgres.yml`, `docker-compose.airflow.yml`, `docker-compose.monitoring.yml`, and `docker-compose.grafana.yml`.
- `git diff --check` completed without whitespace errors.
- All seven project services were running at verification: Kafka, PostgreSQL, MinIO, Airflow, Prometheus, Grafana, and project exporter.

## End-to-end results

- **Batch:** reran `src.batch.process_orders`; run 76 validated and processed 10/10 sample orders, produced five product summaries, wrote Snappy Parquet, uploaded run-scoped outputs to MinIO hot-data, verified sizes, and read back ten orders/five summaries.
- **Streaming:** confirmed one valid order row (order 1001, line total 75000), one malformed record quarantined with its Kafka identity (partition 0, offset 9), PostgreSQL run result SUCCESS (processed 1, failed 1), and committed consumer offset 10 with lag 0.
- **Historical conversion:** reran conversion in apply/idempotency mode; two existing destinations were skipped only after verification. Source CSVs remain in place.
- **Monitoring:** Prometheus targets were UP; exporter reported service availability and Kafka lag; Grafana dashboard was captured.

## Tiering investigation and actual fixture migration

The configured age limits are hot after 7 days and warm after 30 days; production tiering remains `dry_run: true`. Final preview loaded 43 metadata records and found one eligible object, 17 skipped records, and zero migrations. Eligibility requires confirmed original-creation metadata; skipped objects had unconfirmed timestamps or missing metadata. The earlier preview had 13 skips because the final inventory contained additional streaming objects. No production timestamps were changed and no existing production object was migrated.

To verify the migration engine without changing production data, two uniquely named isolated fixtures were created. One completed hot→warm (89 bytes), and one completed warm→cold (90 bytes). For both, destination size, SHA-256, and metadata were verified and the audit reached COMPLETED before the fixture source was removed. Synthetic age metadata was used only for those isolated fixtures. The destination fixtures remain in MinIO as demonstration evidence.

## Submission evidence and package scope

- PDF: `submission/S_RISHI_PRANEETH_REDDY_SWFW_5S_01.pdf` (19 A4 pages).
- ZIP: `submission/S_RISHI_PRANEETH_REDDY_SWFW_5S_01_PROJECT-FILES.zip`.
- Genuine final-demo screenshots: 16 files in `docs/screenshots/final-demo/`.
- Diagram exports: five PNG and five SVG files in `submission/diagrams/`.
- The ZIP includes source, configuration templates, tests, SQL, diagrams, final screenshots, this report, README, and PDF. It excludes `.env`, `.git`, `.venv`, runtime datasets/checkpoints, cache files, backups, and old submission archives.

## Known limitations and verified student details

- Verified student email: `bt24cse113@iiitn.ac.in`; the updated report and ZIP use this address.
- Airflow's final streaming task log endpoint returned HTTP 404 and its attempt log file was unavailable. The successful result was independently checked through MinIO output/quarantine, Kafka offsets, PostgreSQL metadata, and DAG state.
- Production storage remains unchanged; real production migrations require trusted original-creation metadata and an intentional non-dry-run invocation.
