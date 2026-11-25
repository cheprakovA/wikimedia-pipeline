from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path

from src.s3_storage import S3Storage
from src.manifest import load_manifest


def cleanup_raw_files(storage: S3Storage, 
                      prefix: str, 
                      checkpoint_key: str,
                      retention_days: int = 7) -> int:
    deleted_count = 0
    deadline_dt = datetime.now(tz=timezone.utc) - timedelta(days=retention_days)

    processed_files = load_manifest(storage, checkpoint_key)

    for key, last_modified in storage.list_objects(prefix):
        if not key.endswith('jsonl'):
            continue

        if key not in processed_files:
            continue

        if last_modified < deadline_dt:
            storage.delete_object(key)
            deleted_count += 1
            logging.info(f'deleted file from storage: {key}')

    return deleted_count


