# Performance benchmark: Delta Lake snapshot partitions

**Date:** 2026-11-24 (log timestamps).

## Objective

Evaluate the impact of reducing `spark.databricks.delta.snapshotPartitions` from 50 to 2 on the local Wikimedia batch pipeline.

## Methodology

- Docker-based Spark execution; Delta Lake 4.2.0.
- Benchmark mode enabled: no live event collection or retention cleanup appears in the logs.
- Three independent container runs per configuration.
- Intended procedure: restore the same Bronze, Silver and Gold baseline before each run. The logs do not independently verify restoration.
- Measure Bronze-to-Silver and Silver-to-Gold using application timers; measure end-to-end runtime using shell `time` (`real`), including startup and shutdown.
- Compare medians to reduce sensitivity to individual runs.

## Raw results

All durations are in seconds.

| Log file | Snapshot partitions | Bronze → Silver | Silver → Gold | Wall time |
|---|---:|---:|---:|---:|
| `run_50_1.log` | 50 | 31.43 | 31.24 | 79.300 |
| `run_50_2.log` | 50 | 30.15 | 35.11 | 76.667 |
| `run_50_3.log` | 50 | 32.60 | 36.09 | 80.276 |
| `run_2_1.log` | 2 | 23.27 | 13.97 | 50.258 |
| `run_2_2.log` | 2 | 23.11 | 13.37 | 50.082 |
| `run_2_3.log` | 2 | 20.72 | 11.29 | 46.237 |

## Median results

| Metric | 50 partitions (s) | 2 partitions (s) | Reduction | Speedup |
|---|---:|---:|---:|---:|
| Bronze → Silver | 31.430 | 23.110 | 26.5% | 1.36x |
| Silver → Gold | 35.110 | 13.370 | 61.9% | 2.63x |
| End-to-end | 79.300 | 50.082 | 36.8% | 1.58x |

## Analysis

The logs show Stage 3 running with 50 tasks in the baseline and 2 tasks in the tuned configuration. Multiple additional 50-task stages appear in the baseline. Earlier Spark UI observations showed a median shuffle read of zero records in the 50-task stage. This is consistent with excessive partitioning for a small Delta transaction log. Reducing snapshot partitions reduces task scheduling and execution overhead when reconstructing Delta table state. This setting is distinct from `spark.sql.shuffle.partitions`.

Both processing phases improved, with the largest median reduction in Gold processing. All three tuned wall times were lower than all three baseline wall times.

## Decision

Keep `spark.databricks.delta.snapshotPartitions=2` for the current local workload. Re-evaluate as Delta metadata volume and available parallelism grow.

## Limitations

- Only three runs per configuration on one local environment.
- Exact input row counts, baseline checksums, full Spark configuration and output equivalence are not recorded in the supplied logs.
- The logs show cached dependencies; OS and filesystem cache effects were not controlled.
- The measured improvement applies to this workload, not to arbitrary Delta tables or production clusters.

## Reproduction checklist

1. Restore the same raw, Silver and Gold baseline before every run.
2. Enable benchmark mode and keep all other settings fixed.
3. Run each snapshot partition configuration three times in fresh containers.
4. Capture shell wall time and application phase timings in separate logs.
5. Verify output row counts and logical equality, then compare medians.

## Gold Version-Based Skip

**Date:** 2026-11-25

Implemented a Silver Delta version checkpoint to skip Gold recomputation when the source version remains unchanged and all Gold tables exist.

### Benchmark results

Three runs per configuration, with no new input files.

| Metric | Before | After | Speedup |
|---|---:|---:|---:|
| Gold stage | 26.14 s | 5.29 s | 4.94x |
| Total runtime | 41.78 s | 20.42 s | 2.05x |

Total runtime decreased by 51.1%.

### Limitations

- Full Gold recomputation is still required when Silver changes.
- Sequential pipeline execution is assumed.
- Silver table recreation requires checkpoint invalidation.

## VPS resource benchmark

Environment: 8 vCPUs, 23 GiB RAM.

Three runs per configuration without new event ingestion or retention.

| Spark master | Driver memory | CPU limit | Container memory | Mean runtime |
|---|---|---|---|---|
| local[2] | 1 GB | 2 | 3 GB | 52.15 s |
| local[4] | 4 GB | 4 | 6 GB | 49.10 s |

Runtime decreased by 5.85%. The improvement is not statistically validated. Processing throughput under load remains untested.