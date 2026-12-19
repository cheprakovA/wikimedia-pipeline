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

## Collector reconnection

- Observed an HTTP ChunkedEncodingError during historical event consumption.
- The collector handled the exception and resumed consumption using Last-Event-ID.
- After reconnection, the eqiad partition position changed to offset: -1, while codfw continued timestamp-based consumption.
- KafkaSSE uses -1 when timestamp-to-offset resolution returns no matching offset.

**Result:** Automatic reconnection and checkpoint updates were observed.

**Limitation:** Event loss during reconnection was not independently verified.

## VACUUM Recovery Test

**Date:** 2026-12-19

**Scenario:** Validate checkpoint recovery after physical removal of files referenced by an unprocessed DELETE commit.

| Validation | Result |
|---|---|
| Strict checkpoint validation rejects an unprocessed DELETE commit | PASS |
| Relaxed validation accepts a delete-only commit | PASS |
| VACUUM physically removes the deleted file | PASS |
| Relaxed validation rejects an unprocessed INSERT commit | PASS |
| Streaming query resumes from the existing checkpoint | PASS |
| All four expected records are present without duplicates | PASS |

**Result:** The streaming query successfully recovered after VACUUM using `skipChangeCommits=true`.

**Limitations:** The test used an isolated synthetic Delta table with zero-hour retention. It validates the tested recovery scenario, not general VACUUM safety. Production retention remains seven days.