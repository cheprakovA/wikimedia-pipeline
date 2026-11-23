# Data Model

## Silver Layer

### Table: `silver_recent_changes`

Cleaned and deduplicated Wikimedia recent change events.

| Column | Data Type | Nullable | Description |
|---|---|---|---|
| wiki | STRING | NO | Wikimedia project identifier (e.g., enwiki, ruwiki) |
| id | LONG | NO | Change identifier within a Wikimedia project |
| event_timestamp | TIMESTAMP | NO | Timestamp when the change occurred (UTC) |
| title | STRING | YES | Title of the affected page |
| type | STRING | NO | Change type (edit, new, log, etc.) |
| bot | BOOLEAN | YES | Indicates whether the change was made by a bot |

### Data Quality Rules

1. **Primary key:** `(wiki, id)`.
2. **Deduplication:** Keep one record per `(wiki, id)`.
3. **Required fields:** Reject records with missing or null `wiki`, `id`, `event_timestamp`, or `type`.
4. **Type casting:** Convert Unix timestamps to UTC timestamps.
5. **Nullable fields:** Preserve missing `title` and `bot` values as NULL.
6. **Invalid records:** Exclude invalid records from Silver and track rejection counts.

### Storage

- **Bronze:** Raw JSONL files.
- **Silver:** Delta Lake tables.
- **Gold:** Aggregated analytical tables.