# LakePipe

A batch data pipeline in Python 3 (standard library only) that ingests policy
event records, validates them against a schema, quarantines bad records with
reasons, and publishes clean data to a date-partitioned "lake" layout
(`dt=YYYY-MM-DD/part-000.jsonl`, the partitioning style used with Amazon S3
data lakes), with SQL aggregation over SQLite.

Built for a Northwestern Mutual Software Engineer III style role: Python,
Node.js, SQL, S3-style data solutions, CI-friendly testing, Agile delivery.

## What it proves
- **Idempotent ingestion**: every record is content-hashed; re-running the
  same batch accepts 0 new records and changes no aggregates (tested).
- **Data quality gate**: invalid dates, negative amounts, unknown statuses and
  missing fields are quarantined with machine-readable error codes, never
  silently dropped, and never double-counted on re-runs (tested).
- **Deterministic publish**: partitions are written in sorted order; publishing
  twice produces byte-identical files (tested).
- **Exact SQL aggregates**: premium totals by status are computed in SQL and
  asserted to the cent in tests.

## Run
```bash
python3 -m unittest discover -s tests -v   # 9 tests
```

## Honest limits
- Local filesystem stands in for S3; no AWS SDK, no Databricks/Spark — the
  partitioning, validation and idempotency semantics are the real subject.
- Single-process, SQLite-backed; no scheduling/orchestration layer.
