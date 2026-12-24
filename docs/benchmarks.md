# Performance benchmarks

[Current CDF experiments](#cdf-optimization-experiments-december-2026) | [Historical experiments](#historical-batch-and-streaming-experiments)

## Historical batch and streaming experiments

The following results describe earlier architectures, not the current continuous collector and CDF pipeline.

### Delta Lake snapshot partitions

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

## Scheduled Pipeline Benchmark — December 2026

### Configuration

- VPS: 8 vCPUs, 23 GiB RAM.
- Spark: `local[4]`, 4 GB driver memory.
- Airflow: LocalExecutor, 30-minute scheduling interval.
- Sequential execution of six pipeline stages.
- Retention period: 7 days.

### Benchmark Results

| Metric | 2,000 events | 5,000 events | 10,000 events |
|---|---:|---:|---:|
| Completed runs | 29 | 19 | 16 |
| Average duration | 9m 13s | 7m 33s | 6m 31s |
| Minimum duration | 6m 31s | 5m 45s | 4m 50s |
| Maximum duration | 14m 21s | 10m 14s | 8m 19s |
| Events per second | 3.62 | 11.05 | 25.61 |

### Average Stage Duration (seconds)

| Stage | 2,000 | 5,000 | 10,000 |
|---|---:|---:|---:|
| Collect | 19.5 | 17.7 | 18.2 |
| Bronze | 92.4 | 76.9 | 65.8 |
| Silver | 88.7 | 68.9 | 63.0 |
| Gold | 136.1 | 110.3 | 95.7 |
| Retention | 112.0 | 88.2 | 74.7 |
| VACUUM | 100.7 | 87.0 | 69.7 |

### Observations

- Increasing the batch size from 5,000 to 10,000 events improved measured throughput by approximately 2.32x.
- The configured collection volume reached 480,000 events per day.
- Retention and VACUUM accounted for approximately 37% of total execution time.
- All 16 runs in the latest benchmark completed successfully.
- VACUUM was skipped in four runs due to checkpoint safety checks.
- The remaining twelve VACUUM executions removed no files.

## VS Code Remote SSH Performance Impact

### Experiment

- Batch size: 10,000 events.
- 5 runs with VS Code connected.
- 6 runs with VS Code disconnected.
- Identical pipeline configuration.
- Automated host-level monitoring using `pidstat`, systemd, and Airflow BashOperator.

### Results

| Metric | Connected | Disconnected |
|---|---:|---:|
| Average DAG duration | 9m 23s | 8m 26s |
| Average CPU utilization | 40.0% | 37.8% |
| Bronze duration | 90.8s | 73.5s |
| Silver duration | 84.9s | 75.2s |
| Gold duration | 148.9s | 121.9s |

### Findings

Disconnecting VS Code correlated with a 10.2% reduction in average pipeline duration.

Spark remained the primary CPU consumer. No full CPU saturation was observed.

### Limitations

- Small sample size.
- Different execution periods.
- Uncontrolled VPS workload.
- Indirect identification of VS Code processes.
- Correlation does not establish causation.

### Status

Experiment completed. Automated resource monitoring retained for future performance investigations.

### Retention and Checkpoint Interaction

Delta Lake history confirmed that a Silver retention DELETE created version 129 after Gold had processed version 128.

The subsequent VACUUM execution detected checkpoint lag and skipped physical cleanup.

The conservative safety check remains unchanged.

### Limitations

- Benchmarks were conducted under uncontrolled VPS resource contention.
- Skipped VACUUM executions affected average pipeline duration.
- CPU, memory, disk I/O, and CPU steal metrics were not collected.
- The impact of VS Code Server remains unverified.
- Throughput represents collected events divided by pipeline execution time, not continuous ingestion capacity or unique Silver records.
- Maximum sustainable throughput has not been established.

### Next Steps

- Collect VPS resource utilization metrics.
- Investigate VS Code Remote SSH performance impact.
- Optimize Retention and VACUUM scheduling.
- Repeat the benchmark with 10,000 events per run under comparable conditions.
## CDF optimization experiments (December 2026)

The following measurements were recorded during development discussions and Spark UI inspection. Unlike the earlier archived benchmark logs, raw event logs for these experiments are not included in the supplied repository. Values are reported observations, not independently rerun measurements.

### 1. Recompute affected keys with one left join

Fixed Silver snapshot v1564 and CDF v1564, same Spark session, alternating execution order. Each result was cached and materialized with count; bidirectional `exceptAll` checks returned no differences. Old plan used two snapshot scans, three CDF scans and five exchanges; new formatted plan showed one snapshot scan, one CDF scan and two exchanges. These are plan observations, not proof of actual AQE scan reuse.

| Pair | Old (s) | New (s) | Order |
|---|---:|---:|---|
| 1 | 86.514 | 98.194 | New first |
| 2 | 61.665 | 41.593 | New first |
| 3 | 58.511 | 43.475 | Old first |
| 4 | 60.453 | 55.736 | Old first |
| Median | 61.059 | 49.606 | — |
| Mean | 66.786 | 59.750 | — |

Median reduction 18.8% (1.23x speedup). Variability was substantial; the first pair regressed. Other two marts adopted the same pattern and passed correctness tests, but were not separately benchmarked.

### 2. Shuffle parallelism

Same approximately 14.37 million shuffle records, Spark local[4]. Representative task metrics:

| Shuffle partitions | Task duration | Peak execution memory | Memory spill | Disk spill |
|---:|---:|---:|---:|---:|
| 2 | 31 s | 848 MiB | 1.4 GiB | 270.4 MiB |
| 4 | 12 s | 648 MiB | 408 MiB | 75.4 MiB |
| 8 | 5 s | 408 MiB | 216 MiB | 26 MiB |

Eight partitions run in two waves on four cores. Task duration is not total job duration. Selected eight to reduce per-task pressure; snapshot partitions remain two.

### 3. Delta file layout and data skipping

Production page_edit_counts v3 had eight files, all spanning December 13–23. Created a separate test table with `repartitionByRange(8, 'hour')`, yielding non-overlapping hour ranges. Filtering December 22 15:00 returned equal counts.

| Metric | Production layout | Experimental range layout |
|---|---:|---:|
| Files read | 8 | 1 |
| File bytes read | 278.5 MiB | 34.7 MiB |
| Scan output rows | 13,775,579 | 1,660,915 |
| Scan time | 3.0 s | 113 ms |

This demonstrates Delta file-level skipping, not solely Parquet row-group filtering. Production layout was not changed.

On the range table, a 100-row update for the same hour was tested before and after restoring the baseline and adding an explicit target-hour predicate:

| Metric | Key-only MERGE | With target predicate |
|---|---:|---:|
| Target files after skipping | 8 | 1 |
| Target bytes | 294,465,797 | 36,414,779 |
| Scan time | 9.5 s | 2.5 s |
| Rewrite time | 5.6 s | 4.7 s |
| Total MERGE | 15.5 s | 7.3 s |
| Unmodified rows rewritten | 1,660,815 | 1,660,815 |

File skipping reduced scanning, not rewrite amplification within the touched file.

### 4. Dynamic target and source predicates

Fixed CDF v1571–1655, snapshot v1655, experimental range table restored to v0 for each comparison. The affected range was December 20 11:00 through December 23 17:00 UTC (79 hours). Spark local[2], two shuffle partitions; one run per variant. MERGE updated 4,313,759 rows on the replay workload.

| Metric | Baseline | Target predicate | Target + snapshot predicates |
|---|---:|---:|---:|
| Target files | 8 | 3 | 3 |
| Target bytes | 280.8 MiB | 107.3 MiB | — |
| Source materialization | 114 s | 108 s | 55.7 s |
| Target scan | 30.5 s | 19.1 s | 17.2 s |
| Rewrite | 17.8 s | 16.9 s | 18.8 s |
| MERGE total | 162 s | 144 s | ~90 s |

Target skipping reduced files by 62.5% and target bytes by 61.8%. Combined predicates reduced observed MERGE time by approximately 44% (1.8x). Bounds calculation was outside the MERGE timer. Snapshot metadata pruning reduced candidate files from 391 to 172; actual scan read 206.6 MiB and emitted 10,283,949 rows before a subsequent filter retained 5,123,800. Filtered and unfiltered aggregation outputs matched in both directions.

Repeating the combined variant with eight shuffle partitions (local[2] unchanged) yielded approximately the same 90-second MERGE, materialization 50.3 s versus 55.7 s, and lower observed aggregate memory pressure. Spill metrics were absent in the tuned plan; absence is not definitive proof of zero spill. The output used eight files instead of two. Chose eight partitions for production local[4].

### 5. Production observations

| Silver target | Primary marts (s) | Top pages (s) | Spikes (s) | Gold processing total (s) |
|---|---:|---:|---:|---:|
| 1563 initial backfill | — | — | — | 110.13 |
| 1564 incremental | — | — | — | 225.71 |
| 1655 incremental | 194.03 | 9.11 | 2.62 | 205.76 |
| 1655 unchanged | 13.80 | 0.91 | 0.81 | 15.52 |
| Single-range run (target not recorded here) | 139.07 | 9.01 | 3.37 | 151.46 |
| 1658 multi-range implementation | 80.65 | 13.25 | 3.70 | 97.60 |

Gold processing totals exclude Spark startup. The single-range run included a historical outlier from 2014; the later run affected only two consecutive current hours. The 151.46 → 97.60 s observation is not a controlled speedup measurement. Startup varied substantially (roughly 18–50 seconds in these observations). No-change runs still pay version-check and initialization costs.

The v1655 page-count MERGE rewrote 9,461,820 unmodified target rows while inserting 4,313,671 and updating 88; production file layout remains an optimization opportunity. The earlier v1564 MERGE rewrote 6,102,325 unmodified rows while inserting 222,574 and updating 490. Different workloads prevent direct performance comparison.

### Reproduction and reporting

Use isolated test tables, pin CDF and snapshot versions, restore the same target baseline, verify output equality, alternate execution order and record Spark configuration, input rows, file statistics, scan/rewrite metrics, startup and total wall time. Preserve raw event logs and distinguish single-run observations from repeated benchmarks. Never restore or overwrite production tables for a benchmark.
