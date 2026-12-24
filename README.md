# Wikimedia Data Pipeline

A hands-on data engineering project that continuously collects Wikimedia recent-change events, processes them incrementally, and maintains historical hourly analytics on a single Linux VPS. The project explores production-oriented trade-offs in streaming ingestion, Delta Lake change processing, recovery, storage lifecycle management and Spark performance.

**Current architecture (December 2026):** continuous SSE ingestion, scheduled Structured Streaming for Bronze and Silver, and version-bounded Change Data Feed (CDF) processing for Gold.

## Architecture

```mermaid
flowchart LR
    SSE[Wikimedia EventStreams] --> C[Continuous Python collector]
    C --> K[Kafka]
    K --> B[Bronze Delta]
    B --> S[Silver Delta]
    S -->|Bounded CDF + pinned snapshot| G[Three primary Gold marts]
    S -->|Closed-hour inserts| L[Silver late events]
    G --> D[Top pages and activity spikes]
```

| Component | Execution model | Responsibility |
|---|---|---|
| Collector | Long-running Docker service | SSE reconnect, rate limiting, Kafka delivery and durable cursor |
| Bronze | Spark `availableNow` | Raw JSON and Kafka metadata |
| Silver | Spark `availableNow` + MERGE | Validation and deduplication by `(wiki, id)` |
| Gold | Scheduled incremental batch | Recompute affected open hours using CDF and a pinned Silver snapshot |
| Retention / VACUUM | Independent scheduled jobs | Safe logical deletion and physical file cleanup |

All Delta tables and processing checkpoints live in SeaweedFS (S3-compatible storage). Kafka decouples continuous collection from scheduled Spark execution. Airflow orchestrates the processing stages every 30 minutes; collection does not wait for a DAG run.

## Why Change Data Feed?

The original Gold streaming aggregations used a ten-minute event-time watermark. A delayed source stream mixed with newer events advanced the watermark and caused valid historical changes to be discarded by Gold. On December 15, Silver contained 3,289,797 events while the old Gold hourly counts represented only 7.

The replacement uses Delta commit versions for progress and event timestamps for analytical grouping. CDF identifies affected keys; the corresponding Silver snapshot supplies the complete counts. Absolute-value MERGE operations make retries safe without adding the same changes twice. A persisted seven-day finalization boundary protects historical aggregates when Silver records expire; arrivals for closed hours are archived separately.

See the [migration and design rationale](docs/cdf_migration.md) for the investigation, alternatives, algorithm and rollout.

## Analytics

| Mart | Grain / metric |
|---|---|
| `hourly_changes` | Wiki and UTC hour; all valid events |
| `hourly_bot_activity` | Wiki and hour; total, bot count and ratio |
| `page_edit_counts` | Wiki, hour and title; `type = edit` only |
| `top_edited_pages` | Top 10 positive edit counts per wiki and hour |
| `detect_activity_spikes` | Count greater than twice the mean of the previous three observed hourly rows |

## Selected measured results

| Experiment | Observed result |
|---|---|
| CDF aggregation rewrite | Median 61.06 s → 49.61 s (four paired runs, same input) |
| Range-organized test table | Hour filter read 1 of 8 files instead of 8 |
| MERGE target and snapshot predicates | Approximately 162 s → 90 s on a fixed experimental workload |
| Production retention | 12,029,108 Silver rows removed; all five Gold versions unchanged after consuming deletes |
| Production VACUUM | Physical deletion verified; subsequent pipeline and full Gold checks passed |

These are workload-specific observations, not general throughput guarantees. The range-organized table was experimental, not the production layout. See [benchmarks](docs/benchmarks.md) for configurations, raw measurements and limitations.

## Stack and deployment

Python 3.12, PySpark 4.1.4, Delta Lake 4.4.1, Kafka 4.4.0, Hadoop AWS 3.4.2, SeaweedFS, Airflow 3.4.0, PostgreSQL 16, Docker Compose, uv, pytest and Ruff. Versions reflect the supplied repository, not a claim about latest releases.

VPS: 8 vCPUs, approximately 23 GiB RAM. Spark runs in `local[4]` with 4 GiB driver memory, eight shuffle partitions and a 6 GiB container memory limit. Spark History Server exposes execution metrics on loopback port 18080.

## Running the project

Configure root and Airflow `.env` files with deployment-specific credentials and settings; never commit them. Initialize the `wikimedia` bucket, `wikimedia-tests` bucket for integration tests, and `wikimedia.recentchange` Kafka topic (automatic topic creation is disabled).

```bash
docker compose up -d seaweedfs kafka
docker compose build pipeline
docker compose up -d collector history-server
```

Enable CDF on the Silver Delta table before the first Gold backfill (including on a fresh deployment after Silver creation). See [migration](docs/cdf_migration.md). The current Silver creation code does not enable CDF automatically.

```bash
cd airflow
docker compose up airflow-init
docker compose up -d postgres airflow-api-server airflow-scheduler airflow-dag-processor
```

Create the Airflow pool `wikimedia_spark` with one slot. Configure the host monitoring SSH integration before enabling the main DAG. See [orchestration](docs/orchestration.md) for schedules and manual commands.

## Validation

```bash
uv sync --dev
uv run --env-file .env pytest tests/test_cdf_marts.py tests/test_retention.py -v
uv run ruff check .
```

Run the following from the repository root while data writers are stopped:

```bash
docker compose run --rm pipeline python -m scripts.check_gold_quality full
docker compose run --rm pipeline python -m scripts.check_maintenance silver-retention-preview
docker compose run --rm pipeline python -m scripts.check_vacuum_recovery vacuum-dry-run
```

The CDF and maintenance scenarios were exercised during development; the full repository test suite has not been independently verified for this documentation update.

## Documentation

- [CDF migration and architecture decisions](docs/cdf_migration.md)
- [Data model and storage](docs/data_model.md)
- [Orchestration and operations](docs/orchestration.md)
- [Retention, VACUUM and recovery](docs/recovery_tests.md)
- [Performance benchmarks](docs/benchmarks.md)
- [Remaining engineering work](docs/test_backlog.md)
- [Diagnostic scripts](scripts/README.md)

## Current limitations and roadmap

- Single-node deployment; no high availability or global lock for manual writers.
- Continuous ingestion is rate-limited; complete source coverage and end-to-end exactly-once delivery are not established.
- Closed hours are not automatically corrected; late-event reconciliation and retention policy remain future work.
- Historical Gold cannot be reconstructed from expired Silver alone. Checkpoint loss requires controlled recovery, not an automatic backfill.
- Next priorities: checkpoint and event-lag monitoring, storage growth, late-event metrics, recovery hardening, full regression testing and production file-layout optimization.

The original batch and watermark-based streaming modules remain in the repository for historical experiments; use `src.stages.*` for the current deployment.
