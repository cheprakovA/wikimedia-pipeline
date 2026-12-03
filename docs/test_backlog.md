# Wikimedia Pipeline — Test Backlog

Deferred on 2026-11-25. Resume when requested.

## Gold checkpoint and recovery

- [ ] `test_gold_checkpoint_unchanged_on_failure`: build Gold at Silver version 0, append to Silver, simulate a processing failure, assert checkpoint remains 0.
- [ ] `test_gold_retry_after_partial_write`: fail after at least one Gold mart is written; rerun and verify all marts reflect the new Silver version and checkpoint advances only after success.
- [ ] Test missing checkpoint with existing Gold tables: rebuild all marts.
- [ ] Test checkpoint round-trip, overwrite, missing file, malformed JSON, and temporary-file cleanup.

## Additional deferred checks

- [ ] Validate checkpoint and manifest payload types; reject invalid values.
- [ ] Test Bronze retry after successful MERGE but failed manifest save.
- [ ] Verify retention does not remove unprocessed raw files (requires retention logic review).
- [ ] Run the complete pytest suite after updating pipeline call signatures.

## Already implemented (reported or reviewed; full suite not verified)

- Gold skipped when Silver version is unchanged.
- Gold recalculated when Silver version changes.
- Gold rebuilt when a mart is missing.

## Known limitation

Silver version alone does not identify a recreated Delta table. Concurrent writes and table recreation are outside the current design assumptions.

## Investigate VS Code Remote SSH Performance Impact

**Status:** Pending

**Observation:** Pipeline execution time decreased significantly after 18:30, approximately when the local laptop was switched off.

**Hypothesis:** VS Code Server, Pylance, and background file indexing may compete with Spark for VPS resources.

**Test plan:**
- Execute five pipeline runs with VS Code Remote SSH active.
- Execute five runs with VS Code Server stopped.
- Keep batch size, scheduling interval, and Spark configuration unchanged.
- Compare total execution time, individual task durations, CPU utilization, memory usage, disk I/O, and CPU steal time.
- Verify that VS Code background processes are actually stopped.

**Expected outcome:** Determine whether remote development activity contributes to pipeline performance degradation.

**Limitation:** The observed correlation does not establish causation. VPS host contention and changing data volumes may also affect execution time.

## S3 migration — deferred tests

All items below are pending; existing local tests must be adapted to the new interfaces.

### S3 storage (`tests/test_s3_storage.py`)

- [ ] Client factory uses the configured endpoint, region and path-style addressing; no real credentials in tests.
- [ ] Upload sends the correct bucket, key and file bytes; errors propagate.
- [ ] Listing returns `(key, last_modified)` across multiple pages, including empty pages and empty buckets; prefix is forwarded.
- [ ] Delete forwards the correct bucket and key; missing objects are accepted; service errors propagate.

### Collector (`tests/test_collector.py`)

- [ ] Adapt existing SSE reconnect and checkpoint tests to injected storage; reconnect uses the last complete event ID in memory.
- [ ] Successful collection uploads a closed JSONL with the expected records and key, saves checkpoint, then removes the local file; assert operation order.
- [ ] Upload failure preserves local JSONL and previous checkpoint; no local deletion.
- [ ] Checkpoint save failure after upload preserves local file; replay does not duplicate Silver rows.
- [ ] Exhausted SSE retries do not advance the durable checkpoint; verify handling of partial local batches.

### Bronze to Silver (`tests/test_delta.py` or `tests/test_bronze_to_silver.py`)

- [ ] List the configured prefix; ignore non-JSONL and already processed keys; construct valid `s3a://` URIs.
- [ ] Persist full object keys in the manifest only after successful Delta write/MERGE.
- [ ] No new keys: skip Spark data read and MERGE.
- [ ] Existing manifest with missing Silver table: fail safely.
- [ ] Failed read/write leaves manifest unchanged; retry after committed MERGE but failed manifest save is idempotent.
- [ ] Use separate manifest state for local filenames and S3 keys; verify migration does not skip unprocessed objects.

### Retention (`tests/test_retention.py`)

- [ ] Delete only processed JSONL objects older than the UTC deadline; keep recent, unprocessed, non-JSONL and exactly-at-deadline objects.
- [ ] Empty listing or missing manifest: no deletion; corrupt manifest: fail safely.
- [ ] Load manifest once per cleanup; assert correct prefix, deleted keys and count.
- [ ] Delete failure propagates; retry is safe. Future manifest pruning must remove only successfully deleted keys.

### Configuration and orchestration (`tests/test_config.py`, `tests/test_orchestration.py`)

- [ ] Verify S3 endpoint, bucket, prefix and URI configuration; local checkpoint paths remain `Path` objects.
- [ ] Inject one shared storage instance into collector, Bronze and retention; pass consistent prefixes.
- [ ] Retention sees the latest manifest after successful Silver processing; skip downstream stages on failure.
- [ ] Benchmark mode skips collection; verify intended retention behavior.
- [ ] Close S3 client and stop Spark on success and failure, including client initialization failure.

### SeaweedFS integration (isolated test prefix/bucket)

- [ ] Full pipeline: upload Bronze JSONL, build Silver Delta and all four Gold marts; verify known fixture counts and aggregates.
- [ ] Repeat without new objects: skip Silver MERGE and Gold rebuild; versions remain unchanged.
- [ ] Add new and duplicate events: verify incremental MERGE, unique `(wiki, id)` and updated Gold checkpoint.
- [ ] Restart SeaweedFS and pipeline containers: verify persisted objects, Delta tables and local checkpoints.
- [ ] Simulate storage outage and recovery; verify checkpoint ordering and safe replay.
- [ ] Run retention against isolated test data; confirm unprocessed objects survive.

### Open design risks (not yet resolved)

- Local Bronze staging files from failed uploads need a recovery/cleanup policy; source replay availability is limited.
- Existing local Bronze files need an explicit migration policy before retiring local ingestion.
- Gold checkpoint can be stale after a partial rebuild at the same Silver version; invalidate before rebuilding or track completion explicitly.
- Manifest growth and Silver/Delta retention remain unresolved. Do not prune manifest entries before confirmed object deletion.
- Unit tests must not access production buckets or checkpoints; use mocks/Stubber and temporary paths. Keep real SeaweedFS tests opt-in.
- Independent Top-N validation using synthetic data with known expected results.
- Verify ranking, tie-breaking, missing rows and duplicates.
- Verify physical file deletion by Delta VACUUM.
- Verify mutual exclusion between maintenance and ingestion.
- Verify VACUUM protection against an existing lagging checkpoint.