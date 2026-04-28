# Architecture

## Data flow

1. **Source systems** — six upstreams: Core Banking (SQL Server), CRM (Postgres), KYC (parquet exports), Market Data (CSV), Cards (MySQL), FX (CSV).
2. **Azure Data Factory** — schedules and orchestrates ingestion. Each source has a parameterized pipeline that calls `src/ingestion/ingest_source.py` on a Databricks job cluster.
3. **Bronze (Delta)** — raw, append-only, audit-rich. Schema evolution allowed.
4. **Silver (Delta)** — cleaned, deduplicated, PII-masked, conformed schema. Idempotent upserts via `MERGE INTO`.
5. **Gold (Delta + SQL Server)** — pre-aggregated risk fact tables and curated marts. Indexed for sub-second BI queries.
6. **Power BI** — direct query against SQL Server gold tables, refreshed every 15 minutes.

## Compliance controls

- All PII columns are SHA-256 hashed before leaving silver.
- Row-level audit columns (`_ingested_at`, `_source_system`, `_record_hash`) attached at bronze.
- Unity Catalog table ACLs enforced; service principals have least-privilege scopes.
- Secrets resolved at runtime from Azure Key Vault — never committed.
- Every ADF run produces an entry in `dbo.audit_pipeline_runs` for SOX traceability.

## CI/CD

- Pull requests run unit tests (`pytest`), lint (`ruff`), and type checks (`mypy`) on GitHub Actions.
- Merges to `main` trigger Azure DevOps deploy pipelines that promote ADF artifacts (ARM JSON), Databricks bundles, and Terraform changes through dev → stage → prod.

## Observability

- Pipeline metrics emitted to Azure Monitor; alerting on (a) row-count drops > 25% vs 7-day baseline, (b) DQ rule failures, (c) job duration p95 regressions > 50%.

## Performance notes

- Z-ORDER on `(transaction_ts, account_id)` reduced gold query latency by ~38%.
- `spark.sql.shuffle.partitions` tuned per cluster size; default 8 for unit tests.
- Auto Loader used for streaming sources where back-pressure matters.
