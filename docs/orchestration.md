# Pipeline Orchestration

## Architecture

The Wikimedia streaming pipeline is orchestrated using Apache Airflow 3 with LocalExecutor and PostgreSQL as the metadata database.

Airflow runs in a separate Docker Compose environment. Each pipeline stage is executed in an isolated Docker container using DockerOperator.

This approach separates orchestration from data processing and allows individual stages to be monitored, retried, and maintained independently.

## Task Dependencies

The DAG consists of six sequential tasks:

```text
Collect → Bronze → Silver → Gold → Retention → VACUUM
```

| Task | Responsibility |
|---|---|
| Collect | Consume Wikimedia events and publish them to Kafka. |
| Bronze | Ingest Kafka messages into a raw Delta table. |
| Silver | Validate, transform, and deduplicate events. |
| Gold | Update analytical aggregations and batch marts. |
| Retention | Remove outdated records according to retention policies. |
| VACUUM | Remove obsolete Delta Lake data files when eligible. |

## Scheduling and Execution

| Parameter | Value |
|---|---|
| Schedule | Every 15 minutes |
| Retries | 2 |
| Retry delay | 1 minute |
| Maximum active DAG runs | 1 |
| Catchup | Disabled |
| Events per collection | 100 |
| Data retention | 7 days |

Sequential execution prevents overlapping pipeline stages within the same DAG run.

## Data Safety

Spark Structured Streaming checkpoints track processing progress and support recovery after failures.

Silver uses Delta Lake MERGE operations to prevent duplicate records during reprocessing.

Silver and Gold tasks communicate processing status and watermarks through Airflow XCom.

Before removing Bronze or Silver records, the retention stage verifies downstream processing status against committed checkpoints.

Watermarks protect records required for unfinished event-time aggregations.

VACUUM performs additional checkpoint validation before removing obsolete physical files.

## Validation

The following scenarios have been successfully tested:

- Full six-stage DAG execution.
- Communication between tasks through XCom.
- Automatic task retries after a simulated failure.
- Silver duplicate validation.
- Gold aggregation consistency checks.
- VACUUM execution across all seven Delta tables.

## Current Limitations

- No global locking mechanism protects against concurrent external pipeline executions.
- XCom results are currently extracted from container output.
- Physical file deletion through VACUUM has not yet been verified.
- Scheduled execution is undergoing validation.
- End-to-end exactly-once processing has not been established.