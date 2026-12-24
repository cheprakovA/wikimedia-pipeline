# Engineering backlog

Updated December 24, 2026. Prioritize recovery safety and observability over additional architecture changes.

## Priority 1 — recovery and monitoring

- [ ] Guard missing CDF checkpoint when existing Gold tables contain finalized history; require explicit backfill/recovery mode.
- [ ] Document and test checkpoint backup/restore, table identity validation and recovery after unavailable CDF history.
- [ ] Alert on Kafka retention gaps, source event-time lag by source partition/data center, CDF version lag, late-event counts, storage growth and skipped maintenance.
- [ ] Verify the shared Airflow pool remains one slot; add cross-process locking for manual writers.
- [ ] Define late-event logical retention and correction policy; monitor growth before enabling deletion.
- [ ] Investigate upstream codfw backlog and source cursor gaps; do not infer completeness from Gold consistency alone.

## Priority 2 — tests and deployment

- [ ] Run the complete regression suite with `uv run --env-file .env pytest -q`; reconcile legacy interfaces and current stages.
- [ ] Add a sparse multi-interval MERGE integration test, including historical outliers and exact interval boundaries.
- [ ] Verify dependent-mart ranking ties, zero-count exclusion, missing-hour semantics and parameter changes.
- [ ] Exercise failure between late-event write, primary writes and checkpoint save; extend abrupt termination and storage outage tests.
- [ ] Test malformed checkpoint payloads, recreated Delta tables and concurrent-writer rejection.
- [ ] Automate fresh-deployment CDF enablement and validation before first Gold backfill.
- [ ] Verify S3 client lifecycle in stage entrypoints; diagnostic resources already close clients.
- [ ] Validate continuous collector reconnect, delivery failures and shutdown using isolated Kafka/S3; quantify replay and potential source gaps.

## Priority 3 — performance and evolution

- [ ] Benchmark production file layout/compaction for hour-based data skipping; current range layout evidence is experimental.
- [ ] Bound driver-side affected-hour collection and generated predicate size for sparse backlogs.
- [ ] Measure comparable end-to-end workloads including Spark startup, CDF bounds calculation, memory and storage I/O.
- [ ] Evaluate incremental dependent marts rather than full overwrites as historical Gold grows.
- [ ] Consider CDF Structured Streaming with foreachBatch only after monitoring and recovery are mature; retain version-pinned recomputation semantics.

## Completed milestones

Continuous collector, finite Bronze/Silver streaming, CDF Gold backfill and incremental processing, affected-hour pruning, finalization, late-event archive, checkpoint-aware retention and VACUUM, and production continuation after physical cleanup. Targeted tests passed as reported; full-suite status remains unverified.

Historical batch/S3 migration tasks are preserved in [the earlier backlog](history/pre-cdf-test-backlog.md); they are not all applicable to the current architecture.
