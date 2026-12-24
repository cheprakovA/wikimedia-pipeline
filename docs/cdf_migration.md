# Gold migration: watermarks to Delta Change Data Feed

**Status:** deployed and validated in December 2026. This document records the engineering decisions and reported experiments, not a claim of complete historical source coverage.

## 1. Problem and investigation

The first Gold implementation used three stateful Structured Streaming aggregations with a ten-minute event-time watermark. A watermark advances according to observed event time, not according to whether every source partition has delivered its history. Newer eqiad events coexisted with a codfw backlog approximately four days behind. The global watermark advanced and Spark discarded older events from Gold even though Silver accepted them.

For December 15 UTC, Silver contained 3,289,797 records and the old hourly Gold represented 7 (difference: 3,289,790). The investigation also found older timestamps already present in Bronze and a substantial set of log events with missing IDs excluded by Silver validation. The exact cause of the upstream backlog remains unresolved; CDF addresses the aggregation failure, not the upstream delivery problem.

Increasing the watermark would retain more state without guaranteeing coverage of arbitrary delays. Separate streams per data center would add operational and deduplication complexity and would not eliminate within-stream delays. Rebuilding every Gold mart from all Silver data on each run would be simple but increasingly expensive and would lose history after retention. The chosen approach is incremental recomputation by affected keys, with explicit finalization.

## 2. New processing contract

```mermaid
flowchart TD
    A[Read checkpoint L and previous boundary] --> B[Capture Silver version V]
    B --> C{Checkpoint exists?}
    C -->|No| D[Backfill from snapshot V]
    C -->|Yes| E[Read CDF L+1 through V]
    E --> F[Split using previous boundary]
    F --> G[Archive closed-hour inserts]
    F --> H[Find affected open keys and hour ranges]
    H --> I[Read Silver snapshot V with time predicates]
    I --> J[Recompute absolute counts and MERGE three marts]
    G --> K[Save V and new boundary after success]
    J --> K
    D --> K
    K --> M[Refresh dependent marts by source version]
```

The checkpoint is a JSON object in S3, for example:

```json
{
  "source_version": 1677,
  "params": {"finalized_before": "2026-12-17T08:00:00+00:00"}
}
```

- Initial backfill pins one Silver version and overwrites all three primary marts from that snapshot. It does not require CDF history before that version.
- Incremental runs read the inclusive commit range `L + 1` through `V` using `readChangeFeed`, `startingVersion` and `endingVersion`.
- CDF contains inserts, deletes, update preimages and postimages. It identifies which keys changed; it is not the authoritative count of all events in a window.
- The snapshot is read with `versionAsOf=V`. Later Silver commits are deliberately excluded until the next run.
- Distinct affected keys are left-joined to the snapshot. Counting non-null Silver IDs produces zero for keys whose last event was deleted. For page counts, both CDF and snapshot are restricted to `type = edit`.
- MERGE updates or inserts absolute aggregate values. It does not add a CDF delta to an existing count, so repeating the same input is logically idempotent.
- A common checkpoint advances only after late-event handling and all primary marts succeed. There is no multi-table transaction: readers may observe partial progress during a failed run. Retry with the unchanged checkpoint repairs the primary marts.
- Missing primary tables with an existing checkpoint and a checkpoint ahead of Silver are errors. With no new commits, primary writes are skipped, but the finalization boundary may advance.

The dependent top-page and spike marts use independent JSON checkpoints containing their source Gold version and transformation parameters. They read pinned source snapshots, overwrite their outputs, and save progress after success. They can be rebuilt from the primary marts.

## 3. Optimization stages

1. **Baseline:** distinct affected keys, left-semi join to matching snapshot rows, aggregate, left-anti join for missing keys and union zero counts.
2. **Single left join:** replace the two branches with a left outer join from keys to snapshot and `count(id)`. This reduced duplicated scans and exchanges in the formatted physical plan. Output equality was checked using `exceptAll` in both directions.
3. **Target file skipping:** append a static target-hour predicate to the MERGE condition. Delta can use file-level min/max statistics to skip irrelevant files when layout permits. A range-repartitioned experimental table demonstrated the effect; production files still have overlapping ranges.
4. **Snapshot pruning:** apply raw `event_timestamp` predicates before deriving `hour`. This enables Delta file skipping and Parquet predicate pushdown opportunities without relying on optimizer inference through `date_trunc`.
5. **Sparse ranges:** a production batch contained a 2014 event alongside current events, making a single min/max interval span twelve years. Collect distinct affected hours and compress consecutive hours into intervals. The snapshot uses half-open ranges `[start, end + 1 hour)`; MERGE uses inclusive hour ranges. OR the intervals together and AND the target predicate with the business-key condition.
6. **Parallelism:** select eight shuffle partitions for the four-core Spark workload after observing lower per-task memory pressure and spill. Snapshot partition count remains two; these are different settings.

See [benchmarks](benchmarks.md#cdf-optimization-experiments-december-2026) for measured results. The driver-side hour collection and generated predicate size are not bounded yet; extreme sparse backlogs need a fallback strategy.

## 4. Finalization and late arrivals

Gold must retain historical counts after Silver retention. Without finalization, deleting 100 Silver events and later receiving five for the same hour would cause snapshot recomputation to replace 100 with 5.

The current policy is seven days of allowed lateness, calculated from UTC wall-clock time at Gold startup and rounded down to an hour. The boundary is monotonic: `max(previous_boundary, floor_hour(now - 7 days))`. The current implementation uses the function's seven-day default independently of the Bronze `RETENTION_DAYS` setting.

Classification uses the **previous persisted boundary**, not the new one. An event exactly at that boundary is open. This permits processing a backlog before advancing finalization. Closed-hour inserts are written to `data/silver_late_events`, retaining CDF commit version and timestamp; closed-hour deletes are ignored for Gold and are not archived as late events. Late inserts are deduplicated by `(wiki, id)` with the earliest commit in a batch retained, then merged insert-only. Closed-hour updates are not reconciled.

Silver retention deletes only rows strictly before the committed boundary and only when the Silver version equals the Gold checkpoint. The resulting delete commit must subsequently be consumed by Gold; it does not alter finalized counts. The boundary is a policy decision, not proof that all upstream events arrived.

## 5. Migration and production rollout

1. Pause old Gold processing and retention/VACUUM. Keep the old Gold paths and streaming checkpoints intact.
2. Enable CDF on the existing Silver table. For a fresh deployment, create Silver first, then execute the following SQL in a configured Spark session before initial Gold backfill:

```sql
ALTER TABLE delta.`s3a://wikimedia/data/silver_streaming`
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

3. Use new output paths under `data/gold_cdf` and new JSON checkpoint keys. Do not combine the old incomplete Gold history with the new results automatically.
4. Backfill all three primary marts from one pinned Silver version. Initial production backfill completed at Silver v1563 (Gold v0), with four aggregate-total checks passing. Incremental v1564 also passed.
5. Validate replay, snapshot isolation, missing keys, no-change runs, log-only batches, sparse intervals and failure recovery with synthetic and isolated Delta data.
6. Introduce finalization. For an existing CDF checkpoint without a boundary, process the outstanding CDF without filtering closed hours, then establish the boundary. Production migration advanced v1658 to v1670; all five Gold tables reached v6 and full quality checks passed.
7. Preview and execute retention, then consume the resulting delete CDF. Production v1671 preserved all five Gold tables at v6. Enable maintenance only after validation.
8. Run VACUUM dry run, check downstream progress, execute physical cleanup and validate the next main DAG run. See [recovery evidence](recovery_tests.md).

## 6. Recovery constraints

CDF history and time travel depend on retained Delta files and transaction logs. VACUUM must not remove files required by unprocessed consumers. Version equality checks assume the same table identity and serialized writers. Back up checkpoints; do not delete them to resolve errors. The current missing-checkpoint branch automatically overwrites primary marts from retained Silver, which can destroy finalized history after retention. An explicit recovery guard and backup/restore procedure are outstanding work. The old Gold data is not a verified historical backup.
