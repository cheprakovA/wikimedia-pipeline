# Orchestration and operations

## Continuous ingestion

The `collector` Docker Compose service runs `python -u -m src.stages.collect_stage` independently of Airflow. It connects to Wikimedia EventStreams `/v2/stream/recentchange` over SSE and publishes events to Kafka topic `wikimedia.recentchange`. It is rate-limited to 100 events/s by default, not a fixed number per DAG run. The service has a 512 MiB memory limit, one CPU, restart-on-failure and a 90-second shutdown grace period.

The collector reconstructs SSE frames, resumes with `Last-Event-ID`, retries request failures (up to five attempts, five-second delays), handles SIGTERM/SIGINT and flushes Kafka before saving its cursor in S3, approximately every 1,000 events and at connection/shutdown boundaries. Failed delivery prevents checkpoint advancement. Kafka producer idempotence and Silver deduplication reduce replay duplicates but do not establish end-to-end exactly-once delivery. Source cursor expiry and upstream gaps remain possible.

Kafka retains records for 24 hours; a processing outage beyond retained offsets can cause data loss. The Kafka monitoring DAG reads committed Spark offsets and broker boundaries to log lag, invalid offsets and retention gaps. It is not yet a full alerting system.

## Airflow topology

```mermaid
flowchart LR
    M[Start host monitoring] --> B[Bronze] --> S[Silver] --> G[Gold] --> X[Stop host monitoring]
    R[Retention DAG] -. shared pool .-> S
    V[VACUUM DAG] -. shared pool .-> G
    K[Kafka monitoring DAG]
```

| DAG | UTC cron | Tasks / purpose |
|---|---|---|
| wikimedia_pipeline | `*/30 * * * *` | Monitoring start → Bronze → Silver → Gold → monitoring stop |
| wikimedia_retention | `20 */6 * * *` | Logical Bronze/Silver cleanup |
| wikimedia_maintenance | `20 3 * * *` | Checkpoint-gated VACUUM |
| wikimedia_kafka_monitoring | `*/5 * * * *` | Kafka lag diagnostics |

Main DAG retries twice with one-minute delay; maintenance and Kafka monitoring retry once. All use `max_active_runs=1` and `catchup=False`. Main processing and maintenance Spark tasks share `wikimedia_spark`; configure it with exactly one slot in Airflow. This serializes Spark tasks, not entire DAG runs. Maintenance can run between stages and may safely skip when checkpoints lag. Manual Docker executions bypass the pool and must not overlap writers.

The main DAG uses DockerOperator with image `wikimedia-pipeline:0.1`, shared network and Ivy cache, host event-log mount, 6 GiB memory limit, Spark local[4], driver 4g and eight shuffle partitions. Compose additionally limits the manual pipeline container to four CPUs. UTC is set for Spark and container processes. The monitoring BashOperators invoke a host-side SSH service; configure the key, known_hosts, host alias and monitoring service separately. The stop task uses `all_done`; a watcher with `one_failed` preserves DAG failure status. Host monitoring scripts are not included in the supplied archive.

## Manual operations

Pause the main, retention and maintenance DAGs and wait for active writers to finish before manual writes or consistent multi-table checks. The collector may continue publishing to Kafka. Rebuild the image after code changes.

```bash
docker compose build pipeline
docker compose run --rm pipeline python -m src.stages.bronze_stage
docker compose run --rm pipeline python -m src.stages.silver_stage
docker compose run --rm pipeline python -m src.stages.gold_stage
```

Read-only checks:

```bash
docker compose run --rm pipeline python -m scripts.check_gold_quality full
docker compose run --rm pipeline python -m scripts.check_maintenance checkpoint
docker compose run --rm pipeline python -m scripts.check_maintenance silver-retention-preview
docker compose run --rm pipeline python -m scripts.check_vacuum_recovery delta-tables-properties
docker compose run --rm pipeline python -m scripts.check_vacuum_recovery vacuum-dry-run
```

After reviewing the previews and checkpoint state, maintenance commands are:

```bash
docker compose run --rm pipeline python -m src.stages.retention_stage
docker compose run --rm pipeline python -m src.stages.vacuum_stage
```

Run Gold after Silver retention to consume delete commits before VACUUM. Do not force a VACUUM by disabling retention safety or resetting checkpoints. See [recovery and safety](recovery_tests.md).

## Observability

Spark event logs are persisted in `data/spark-events` and read by History Server on `127.0.0.1:18080`. Airflow UI and History Server can be accessed via SSH forwarding. Stage logs separate Spark initialization from processing duration. Existing Kafka monitoring and host monitoring are foundations for future dashboards and alerts; monitor source event-time lag, CDF version lag, late-event counts, disk growth, skipped maintenance and stage failures.
