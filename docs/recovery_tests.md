# Recovery, retention and VACUUM

## Safety model

| Operation | Preconditions | Effect |
|---|---|---|
| Bronze retention | Committed Bronze→Silver offset fully consumed (strict check) | Delete old Kafka-timestamp rows |
| Silver retention | Valid finalized_before, exact Silver/CDF checkpoint equality, all three primary Gold tables exist | Delete rows strictly before boundary |
| VACUUM | Bronze offset consumed or only verified delete-only commits remain; exact Silver/CDF checkpoint equality; all seven required tables exist | Physically remove eligible obsolete files; optional late-event table included |

Bronze checkpoint validation checks the committed offset, Delta table ID and initial-snapshot state. Relaxed VACUUM validation accepts only commits containing data-changing removes and optional commitInfo, not adds or unknown actions. Missing commit JSON blocks cleanup. The current retention stage uses strict Bronze validation, while VACUUM uses the relaxed mode. Silver retention skips when Silver is ahead and fails on an invalid or ahead checkpoint. All VACUUM prerequisites are checked before the first deletion, but cleanup across tables is not atomic.

Logical retention and physical file retention are separate. Bronze retention defaults to seven days; Silver follows the persisted seven-day finalization boundary. The eight production tables had no explicit `delta.deletedFileRetentionDuration` override, so the default seven-day obsolete-file retention applied. VACUUM does not delete active data or enforce a logical retention policy for late events. Old Gold paths are excluded from maintenance.

## Automated validation

| Area | Covered scenarios |
|---|---|
| CDF marts | Initial backfill, incremental changes, no changes, log-only events, failure after partial writes, missing Gold table |
| Time predicates | Sparse affected-hour ranges and half-open snapshot boundaries |
| Finalization | UTC validation, monotonic cutoff, exact boundary, late inserts, delete-only retention, no-change advancement, migration from checkpoint without boundary, retry after failure |
| Late-event MERGE | Duplicate keys, earliest commit within batch, replay |
| Silver retention | Missing/invalid checkpoint, ahead/behind versions, exact boundary preservation, missing Gold table |
| VACUUM guards | Four CDF version cases; mocked stage with blocked/allowed checkpoints, optional late table and missing required table; Spark shutdown |

Tests are in `tests/test_cdf_marts.py`, `tests/test_retention.py` and `tests/test_transformations.py`. The user reported targeted tests passing during development, including the final retention/VACUUM tests. This documentation update did not execute tests or verify the entire suite. Integration fixtures use `wikimedia-tests` and isolated prefixes; never target production data for destructive tests.

## Production evidence — December 24, 2026 (UTC)

### Finalization migration and logical retention

| Metric | Before retention | After retention |
|---|---:|---:|
| Silver version | 1670 | 1671 |
| Silver rows | 32,644,614 | 20,615,506 |
| Rows eligible for deletion | 12,029,108 | 0 |
| CDF checkpoint | 1670 | 1670 (before Gold consumes deletes) |

The preview predicted the exact deletion count (36.85% of Silver). Gold then consumed Silver v1671, advanced the boundary from December 17 05:00 to 06:00 UTC, and preserved all five Gold tables at v6. Full Gold consistency passed. This validates preservation of the observed finalized aggregates, not completeness of historical Wikimedia data.

### Physical cleanup

| Table | Initial DRY RUN | Subsequent DRY RUN |
|---|---:|---:|
| Bronze | 606 | 0 |
| Silver | 459 | 1 |
| Five Gold tables | 0 | 0 |
| Late events | 0 | 0 |

The Silver VACUUM log reported deletion of 458 files and directories. The remaining eligible file was not investigated further; eligibility can change with time. The supplied output does not include the exact Bronze deletion log, so the table reports observed dry-run counts rather than claiming an exact physical deletion count for Bronze.

After VACUUM, Silver and checkpoint were v1676 and all five Gold tables v10. Following the next main DAG run, Silver and checkpoint reached v1677, all five Gold tables v11, and the user reported all quality checks passing. The finalization boundary was December 17 08:00 UTC. This is evidence of successful continuation after physical cleanup.

## Quality checks and recovery procedure

`check_gold_quality full` pins Silver to the CDF checkpoint and reads captured Gold versions. It compares open-hour totals and distributions, and checks dependent marts against their source versions and parameters. Run with writers stopped; it does not validate finalized historical counts against deleted Silver records.

On a partial Gold failure, preserve the checkpoint and rerun Gold; absolute MERGE values and insert-only late-event writes support replay. If required history is unavailable, a table is missing, or a checkpoint is lost, stop maintenance and investigate backups. Never automatically reset a checkpoint after retention: the existing backfill branch can overwrite historical Gold with only retained Silver data. Table recreation and cross-table atomicity are not handled by version equality alone.

Earlier streaming recovery experiments, including the isolated zero-hour VACUUM test, are preserved in [historical recovery notes](history/pre-cdf-recovery.md). Zero-hour retention is not a production setting.
