# Data Model
## Storage

- **Bronze:** Raw JSONL files.
- **Silver:** Delta Lake tables.
- **Gold:** Aggregated analytical tables.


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

## Gold Layer

The Gold layer contains analytical Delta tables derived from Silver events. Each table is designed for a specific analytical use case.

### hourly_changes

**Purpose:** Track hourly editing activity across Wikimedia projects.

| Column | Data type | Description |
|---|---|---|
| hour | TIMESTAMP | Hour start in UTC |
| wiki | STRING | Wikimedia project identifier |
| event_count | LONG | Total number of events |

- **Grain:** One row per wiki per observed hour.
- **Logical key:** `(hour, wiki)`
- **Aggregation:** Count all events grouped by hour and wiki.

### hourly_bot_activity

**Purpose:** Measure automated activity across Wikimedia projects.

| Column | Data type | Description |
|---|---|---|
| hour | TIMESTAMP | Hour start in UTC |
| wiki | STRING | Wikimedia project identifier |
| event_count | LONG | Total number of events |
| bot_count | LONG | Number of bot-generated events |
| bot_ratio | DOUBLE | Proportion of bot-generated events |

- **Grain:** One row per wiki per observed hour.
- **Logical key:** `(hour, wiki)`
- **Aggregation:** Count total and bot-generated events.
- **Formula:** `bot_ratio = bot_count / event_count`
- **Expected range:** `0.0–1.0`

### top_edited_pages

**Purpose:** Identify the most frequently edited pages within each Wikimedia project.

| Column | Data type | Description |
|---|---|---|
| wiki | STRING | Wikimedia project identifier |
| title | STRING | Page title |
| edit_count | LONG | Number of edit events |
| rank | INT | Page rank within the wiki |

- **Grain:** One row per ranked page per wiki.
- **Logical key:** `(wiki, title)`
- **Filter:** Only events with `type = 'edit'`.
- **Ranking:** Descending edit count, ascending title for ties.
- **Limit:** Top 10 pages per wiki by default.
- **Time scope:** All available Silver data.

### activity_spikes

**Purpose:** Detect unusually high hourly activity.

| Column | Data type | Description |
|---|---|---|
| hour | TIMESTAMP | Hour start in UTC |
| wiki | STRING | Wikimedia project identifier |
| event_count | LONG | Current hourly event count |
| avg_previous | DOUBLE | Average event count over previous intervals |
| is_spike | BOOLEAN | Activity spike indicator |

- **Grain:** One row per wiki per observed hour.
- **Logical key:** `(hour, wiki)`
- **Source:** `hourly_changes`
- **Window:** Previous three observed hourly records within each wiki, ordered by hour.
- **Detection rule:** `event_count > 2 * avg_previous`
- **Missing history:** If no previous records exist, `is_spike` is false.

### Current Limitations

- Gold tables are rebuilt using overwrite mode.
- Hours without events are not generated.
- Spike detection uses observed intervals rather than consecutive clock hours.
- Page rankings include all namespaces represented in Silver.
- Logical key uniqueness is validated through tests rather than enforced by Delta Lake.