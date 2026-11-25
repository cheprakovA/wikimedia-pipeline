# Wikimedia Data Pipeline

An end-to-end data engineering project for collecting, processing, and analyzing real-time Wikipedia changes using Wikimedia EventStreams.

## Tech Stack

- Python, PySpark, SQL
- Delta Lake
- SeaweedFS (S3-compatible object storage)
- Docker Compose
- Pytest

## Architecture

```text
Wikimedia EventStreams
        |
   Python Collector
        |
   Bronze (JSONL)
        |
   Silver (Delta Lake)
        |
   Gold (Delta Lake)
```

All data layers are stored in SeaweedFS. Checkpoints and processing manifests are stored locally.

## Features

- Incremental data processing
- Deduplication and idempotent Delta MERGE
- Checkpoint-based recovery
- Version-based Gold layer recalculation
- Raw data retention
- Spark performance monitoring

## Analytics

- Hourly editing activity
- Bot activity ratio
- Most edited pages
- Activity spike detection

## Running the Pipeline

```bash
docker compose up -d seaweedfs
docker compose build pipeline
docker compose run --rm pipeline
```

S3 credentials must be configured in `.env`.

## Roadmap

- [ ] Kafka integration
- [ ] Spark Structured Streaming
- [ ] Event-time processing and watermarking
- [ ] Streaming recovery and fault tolerance
- [ ] Extended S3 integration tests
- [ ] Cloud deployment