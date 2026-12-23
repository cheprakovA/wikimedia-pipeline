# Manual checks and test migration

Run from the repository root. Stop Gold writers before Gold validation. All production diagnostics are read-only; the vacuum scenario writes only disposable local tables and is not a validation of the current CDF retention policy.

```bash
TZ=UTC uv run --env-file .env python -m scripts.check_gold_quality totals
TZ=UTC uv run --env-file .env python -m scripts.check_gold_quality full
TZ=UTC uv run --env-file .env python -m scripts.check_streaming quality
```

Docker: `docker compose run --rm --build pipeline python -m scripts.check_gold_quality totals`.

Other commands (same Python invocation):
- `scripts.check_gold_quality versions`: checkpoint and table versions.
- `scripts.check_streaming stats|lag|missing`: timestamp stats, ingestion lag, missing valid Bronze keys (diagnostic, not proof of loss).
- `scripts.check_delta_cdf`: bounded pending CDF and affected hours.
- `scripts.check_delta_sizes PATH`: file counts, bytes, history.
- `scripts.check_kafka`: partition lag and retention gaps using production monitoring code.
- `scripts.check_maintenance`: Bronze consumption status.
- `scripts.check_vacuum_recovery`: isolated legacy streaming recovery experiment; local Spark only.
- `scripts.benchmark_delta START END`: read-only shuffle benchmark, not an automated correctness test.

Full Gold validation compares positive-count rows with batch recomputation and checks dependent marts against their recorded parameters. Zero-count tombstones are permitted. This is a regression check, not an independent oracle; use hand-calculated fixtures in pytest. Totals assume all retained Silver data corresponds to Gold; revisit after retention redesign. Do not run full checks concurrently with writers or retention. Latest Gold versions cannot prove a successful cross-table commit after a partial failure.

## Migration plan for pytest

| Priority | Production functions | Required independent cases |
|---|---|---|
| P0 | streaming_collector.collect/save_checkpoint; KafkaEventProducer | multiline SSE, reconnect Last-Event-ID, flush before checkpoint, failed delivery, shutdown, retry limit; mock HTTP/Kafka/storage |
| P0 | kafka_to_bronze.run_pipeline | Kafka metadata, restart offsets, no duplicate ingestion on replay; isolated topic |
| P0 | transform_bronze_to_silver; streaming_bronze_to_silver.process_batch/run_pipeline | malformed JSON, null/blank keys, duplicate keys within/across batches, same id different wiki, retry, timestamp UTC |
| P0 | run_cdf_marts; merge_cdf_mart | initial backfill, append, no changes, empty metadata-only commit, multiple commits, partial failure and retry, snapshot isolation, missing output, checkpoint ahead, delete/update pre/postimage, log-only events |
| P0 | get_affected_hour_ranges/build_snapshot_predicate/build_merge_predicate | empty, singleton, duplicates, sparse historical hours, half-open bounds, SQL OR precedence with different wiki/title, UTC |
| P0 | hourly_changes_cdf/hourly_bot_activity_cdf/page_edit_counts_cdf | exact affected keys only, zero tombstones, null bot, edit-to-log and log-to-edit, title/wiki/hour changes |
| P0 | retention helpers | uncommitted offsets, source id mismatch, delete-only vs mixed commit, missing log, CDF checkpoint lag, vacuum safety; retention policy must be decided first |
| P1 | rank_top_edited_pages/detect_activity_spikes | ties, zero counts, separate wiki/hour, top N; first row, threshold equality, gaps, previous N rows vs hours |
| P1 | run_batch_mart | skip unchanged, parameter change, missing output, pinned snapshot, failure before checkpoint |
| P1 | manifest/S3Storage/checkpoins | missing keys, roundtrip, legacy checkpoint format, numeric committed batch IDs, pagination, errors |
| P1 | kafka_monitoring | OK, DATA_LOSS, INVALID_OFFSET, UNKNOWN, new partition without committed offset |

Existing tests were not supplied; reconcile this list with actual coverage before adding cases. Use unique test prefixes and independent setup, package-scoped Spark, and `TZ=UTC uv run --env-file .env pytest`. Do not import scripts that launch jobs at module level. Reuse synthetic_data.create_batch and common.assert_same_rows as needed; migrate fixtures into tests when appropriate.

## Removed or consolidated

- check_pipeline, check_silver_to_gold: obsolete batch/streaming experiments; ranking and Gold checks replaced by current CDF checks.
- check_bronze_to_silver: history-only code moved to check_delta_sizes.
- check_streaming_collector: live producer with obsolete max_events argument; replace with mocked collector tests.
- check_watermark: fixture moved to synthetic_data; old watermark checks removed from current Gold diagnostics.
- check_streaming_retention: old Gold watermark inspection removed; Bronze checkpoint inspection retained.
- kafka_lag: replaced by check_kafka using current monitoring implementation.
- test_vacuum_recovery: replaced by isolated check_vacuum_recovery.
- check_delta_cdf: stateful experiments and hard-coded versions removed; scenarios recorded above; shuffle benchmark retained separately. Data skipping experiments that restore shared tables removed; recreate on isolated data if needed.
- check_gold_quality/check_streaming: replaced hard-coded versions and old paths, removed commented experiments and live pipeline writes.

## Source review findings (not changed)

- transformations.py defines detect_activity_spikes twice; later definition wins. Gold stage imports the correct module. Remove duplicate after reviewing legacy callers.
- run_cdf_marts skips unchanged versions without verifying all outputs exist. Test missing output and decide recovery policy.
- calculate_kafka_lag indexes committed offsets directly; a new partition can raise KeyError.
- New Silver creation in streaming_bronze_to_silver.process_batch does not explicitly enable CDF; test fresh deployment.
- Retention semantics for CDF deletes and historical Gold are unresolved. Do not enable retention based on these checks alone.

Validation of this archive: Python syntax compilation only; no live Spark, Kafka, S3 or pytest execution. Production src is unchanged.
