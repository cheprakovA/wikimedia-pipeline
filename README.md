# Wikimedia Data Pipeline

An end-to-end data engineering project for collecting, processing, and analyzing Wikipedia changes from Wikimedia EventStreams. The pipeline implements incremental stream processing, Delta Lake storage, event-time analytics, failure recovery, and automated orchestration on a cloud VPS.

## Tech Stack

- **Processing:** Python, PySpark, Spark SQL, Structured Streaming
- **Messaging:** Apache Kafka
- **Storage:** Delta Lake, SeaweedFS (S3-compatible object storage)
- **Orchestration:** Apache Airflow 3, LocalExecutor, DockerOperator, PostgreSQL
- **Infrastructure:** Docker Compose, Linux VPS
- **Development and monitoring:** uv, Pytest, Spark History Server

## Architecture

```mermaid
flowchart TD
    A[Wikimedia EventStreams] --> B[Python Collector]
    B --> C[Apache Kafka]
    C --> D[Bronze: Raw Delta Events]
    D --> E[Silver: Validated and Deduplicated Events]
    E --> F[Gold: Hourly Changes]
    E --> G[Gold: Bot Activity]
    E --> H[Gold: Page Edit Counts]
    F --> I[Activity Spikes]
    H --> J[Top Edited Pages]
```

All Delta tables and streaming checkpoints are stored in SeaweedFS. Kafka decouples event collection from processing. Spark runs in local mode on a single VPS, using finite Structured Streaming queries with the `availableNow` trigger.

### Data Layers

| Layer | Responsibility |
| --- | --- |
| Bronze | Preserve raw Kafka messages and ingestion metadata. |
| Silver | Parse, validate, normalize, and deduplicate events using `(wiki, id)` as the business key. |
| Gold | Maintain event-time aggregations and derived analytical marts. |

The original batch pipeline is retained alongside the streaming implementation.

## Orchestration

```mermaid
flowchart LR
    A[Collect] --> B[Bronze] --> C[Silver] --> D[Gold] --> E[Retention] --> F[VACUUM]
```

Airflow runs in a separate Docker Compose environment. Each stage executes in an isolated container using DockerOperator.

| Setting | Value |
| --- | --- |
| Schedule | Every 15 minutes |
| Events per collection | 100 |
| Task retries | 2 |
| Retry delay | 1 minute |
| Maximum active DAG runs | 1 |
| Catchup | Disabled |
| Record retention | 7 days |

The collection size and execution frequency are deliberately limited to control resource usage. Scheduled execution is currently undergoing validation.

## Features

- SSE event collection with reconnect and checkpoint handling.
- Kafka ingestion with an idempotent producer.
- Incremental processing using Spark Structured Streaming and persistent checkpoints.
- Silver deduplication using insert-only Delta MERGE operations.
- Event-time aggregations with a 10-minute watermark.
- Incremental Gold updates and source-version-based batch mart recalculation.
- Checkpoint-aware record retention and Delta VACUUM.
- Airflow task retries and processing-state exchange through XCom.
- Spark event logs and performance monitoring through Spark History Server.

## Analytics

| Mart | Description |
| --- | --- |
| `hourly_changes` | Number of changes per wiki and hourly window. |
| `hourly_bot_activity` | Bot activity counts and ratios per wiki and hour. |
| `page_edit_counts` | Edit counts per page, wiki, and hour. |
| `top_edited_pages` | Top 10 edited pages per wiki and hour. |
| `detect_activity_spikes` | Activity exceeding twice the average of the previous three observed hourly windows. |

## Running the Pipeline

### Prerequisites

- Docker Engine and Docker Compose.
- Root project `.env` containing S3 credentials.
- Airflow `.env` containing the database password, shared JWT secret, and Docker socket group ID.

### Start the data infrastructure

From the repository root:

```bash
docker compose up -d seaweedfs kafka
docker compose build pipeline
```

Ensure the `wikimedia` S3 bucket and `wikimedia.recentchange` Kafka topic are initialized before running the pipeline.

### Start Airflow

```bash
cd airflow
docker compose up airflow-init
docker compose up -d postgres airflow-api-server airflow-scheduler airflow-dag-processor
```

Open the Airflow UI on port `8080` using SSH port forwarding when working remotely. Enable the `wikimedia_pipeline` DAG to start scheduled execution.

### Manual streaming execution

From the repository root, with the Airflow DAG paused and no active pipeline run:

```bash
docker compose run --rm pipeline python -m src.streaming_pipeline
```

Do not run manual data-modifying commands concurrently with the Airflow pipeline.

## Reliability and Data Safety

- Collector progress is saved after Kafka producer delivery is confirmed.
- Streaming checkpoints track committed processing progress across stages.
- Silver MERGE operations prevent duplicate business keys during replay.
- Retention checks committed downstream offsets before removing Bronze and Silver records.
- Watermarks constrain deletion of records required for event-time aggregations.
- VACUUM checks downstream checkpoint progress before removing eligible obsolete files.
- Sequential orchestration and a single active DAG run prevent overlap within the main DAG.

## Validation and Performance

The following scenarios have been tested:

- Recovery after interruption between collection, Bronze ingestion, and Silver processing.
- Recovery after a simulated failure following a Silver Delta MERGE commit.
- Silver duplicate checks and latest-window Gold aggregation consistency checks.
- Full six-stage Airflow DAG execution and simulated task failure with retries.
- VACUUM execution across all seven Delta tables (no eligible files deleted during the observed run).

The project has been deployed to a Linux VPS with 8 vCPUs and approximately 23 GiB of RAM. Spark uses `local[4]` with 4 GiB of driver memory and a 6 GiB pipeline container memory limit.

## Documentation

- [Data model](docs/data_model.md)
- [Recovery tests](docs/recovery_tests.md)
- [Performance benchmarks](docs/benchmarks.md)
- [Airflow orchestration](docs/orchestration.md)
- [Test backlog](docs/test_backlog.md)

## Roadmap

- [x] Batch pipeline and Delta Lake storage
- [x] S3-compatible storage integration
- [x] Kafka integration
- [x] Spark Structured Streaming
- [x] Event-time processing and watermarking
- [x] Streaming recovery tests
- [x] Cloud VPS deployment
- [x] Airflow orchestration and task retries
- [x] Checkpoint-aware retention and VACUUM integration
- [ ] Validate consecutive scheduled DAG runs
- [ ] Verify physical file deletion through VACUUM
- [ ] Extend automated integration and data quality tests
- [ ] Add cross-process execution locking
- [ ] Improve monitoring and alerting

## Current Limitations

- The pipeline processes bounded samples rather than continuously ingesting the full Wikimedia event stream.
- Single-node deployment does not provide high availability.
- External manual executions are not protected by a global lock.
- XCom state is extracted from container output, which is sensitive to log ordering.
- Recovery tests do not establish end-to-end exactly-once delivery.
- Full historical Gold consistency and physical VACUUM deletion require further validation.
