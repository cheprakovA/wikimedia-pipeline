# Data model

All paths below are relative to `s3a://wikimedia/`. The current pipeline uses Delta Lake, not raw JSONL objects, for Bronze, Silver and Gold. Legacy paths remain separate.

## Bronze — `data/bronze_streaming`

| Column | Type | Meaning |
|---|---|---|
| key | STRING | Kafka message key |
| raw_json | STRING | Original event payload |
| topic | STRING | Kafka topic |
| partition | INT | Kafka partition |
| offset | LONG | Kafka offset |
| kafka_timestamp | TIMESTAMP | Kafka record timestamp, used for Bronze retention |

Bronze preserves source payloads and Kafka metadata for replay and investigation. It can contain incomplete events and repeated source events.

## Silver — `data/silver_streaming`

| Column | Type | Validation |
|---|---|---|
| wiki | STRING | Required, nonblank |
| id | LONG | Required |
| title | STRING | Required, nonblank |
| type | STRING | Required, nonblank |
| bot | BOOLEAN | Nullable |
| event_timestamp | TIMESTAMP | Required; Unix timestamp converted in UTC |

Logical key: `(wiki, id)`. Each micro-batch is deduplicated and merged insert-only. These are application-level constraints, not declared database primary keys or NOT NULL constraints. Missing IDs, including some log events, are excluded. Deduplication is limited to keys still retained in Silver. Bronze raw payloads may include user information; avoid publishing raw production samples.

## Late events — `data/silver_late_events`

Same business columns as Silver, plus `_commit_version` (LONG) and `_commit_timestamp` (TIMESTAMP). Only inserts for already finalized hours are archived. Logical key `(wiki, id)`; insert-only MERGE. This table is not an input to current Gold marts. No logical retention or correction policy has been implemented for it.

## Gold — `data/gold_cdf/`

| Table | Logical key | Measures / additional fields |
|---|---|---|
| hourly_changes | wiki, hour | event_count (LONG) |
| hourly_bot_activity | wiki, hour | event_count, bot_count (LONG); bot_ratio (DOUBLE) |
| page_edit_counts | wiki, hour, title | edit_count (LONG) |
| top_edited_pages | wiki, hour, title | edit_count (LONG), rank (INT) |
| detect_activity_spikes | wiki, hour | event_count (LONG), avg_previous (DOUBLE), is_spike (BOOLEAN) |

`hour` is the UTC hour start (TIMESTAMP). Counts include all valid Silver events except page counts, which include only `type = edit`. Null bot values contribute zero to bot_count but remain in the denominator. A recomputed empty key retains a zero count; bot_ratio is NULL for zero total events. Missing hours are not synthesized.

Top pages use row_number ordered by descending edit_count and ascending title, per wiki/hour, excluding zero counts. Default top N is 10. Spikes use the previous three observed rows per wiki, not necessarily three consecutive clock hours; the threshold is strictly greater than twice their mean. No prior average yields `is_spike = false`.

Finalized hours remain in Gold after Silver expiration. Open-hour totals can be reconciled against retained Silver; finalized history cannot be independently reconstructed from current Silver alone.

## Checkpoints

| Key (relative to bucket) | Format / purpose |
|---|---|
| `checkpoints/streaming_collector.json` | SSE last_event_id |
| `checkpoints/kafka_to_bronze/` | Spark streaming offsets and commits |
| `checkpoints/bronze_to_silver/` | Spark Delta streaming offsets and commits |
| `checkpoints/silver_to_gold/silver_gold_cdf.json` | Silver source_version and finalized_before |
| `checkpoints/silver_to_gold/top_edited_pages_cdf.json` | Page counts source version and top_n |
| `checkpoints/silver_to_gold/activity_spikes_cdf.json` | Hourly counts source version and history_size |

Paths are configurable in `src/config.py`. Do not share checkpoint locations between legacy and current pipelines.
