from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path


def cleanup_raw_files(directory: Path, retention_days: int = 7) -> int:
    deleted_count = 0
    deadline_dt = datetime.now(tz=timezone.utc) - timedelta(days=retention_days)

    for file in directory.glob('event_*.jsonl'):
        if not file.is_file():
            continue

        modified_dt = datetime.fromtimestamp(file.stat().st_mtime, tz=timezone.utc)

        if modified_dt < deadline_dt:
            file.unlink()
            deleted_count += 1
            logging.info(f'deleted file: {file}')

    return deleted_count


