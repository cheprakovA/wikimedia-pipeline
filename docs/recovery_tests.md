# Pipeline Recovery Tests

## Recovery scenarios

| Scenario | Result |
|---|---|
| Restart after Kafka ingestion | Passed |
| Restart after Bronze ingestion | Passed |
| Restart after Silver ingestion | Passed |
| Failure after Silver MERGE, before checkpoint commit | Passed |
| Incomplete Wikimedia Event | Passed |

## Micro-batch failure recovery

An intentional exception was raised after a successful Delta MERGE.

The pipeline was restarted without collecting new events or modifying checkpoints.

| Table | Before restart | After restart |
|---|---:|---:|
| Bronze | 2460 | 2460 |
| Silver | 2405 | 2405 |
| Hourly changes | 80 | 82 |
| Hourly bot activity | 80 | 82 |
| Page edit counts | 1107 | 1133 |
| Top edited pages | 287 | 292 |
| Activity spikes | 80 | 82 |

## Scenario 5: Incomplete Wikimedia Event

**Status:** Passed

**Failure:** An incoming event contained only `$schema` and `meta` fields. The Kafka producer raised `KeyError` because the `wiki` field was missing.

**Fix:**
- Replaced mandatory key access with `event.get('wiki')`.
- Added diagnostic logging for incomplete events.
- Preserved incomplete events in Bronze for further investigation.

**Validation:**
- Collector successfully processed an incomplete event.
- All six Airflow tasks completed successfully.
- Silver data quality and duplicate checks passed.
- Gold aggregation validation passed.

**Limitation:** The root cause of the incomplete source event remains unknown.

### Validation

- No duplicate `(wiki, id)` keys in Silver.
- Latest hourly aggregation quality check passed.
- All Gold tables were updated.
- Batch 20 checkpoint commit was created after restart.
- Bronze and Silver Delta versions remained unchanged.

### Limitations

- Full validation of all Gold tables remains in the test backlog.
- End-to-end exactly-once guarantees have not been established.
- Abrupt process termination was not tested.