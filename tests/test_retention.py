from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from unittest.mock import MagicMock, Mock

from src.retention import cleanup_raw_files
from src.s3_storage import S3Storage


def test_cleanup_raw_files():
    now = datetime.now(timezone.utc)

    objects = [
        ('event_old.jsonl',         now - timedelta(days=10)),
        ('event_new.jsonl',         now - timedelta(days=1 )),
        ('event_unprocessed.jsonl', now - timedelta(days=10)),
        ('other.txt',               now - timedelta(days=10)),
    ]

    storage_mock = MagicMock(spec=S3Storage)
    storage_mock.list_objects.return_value = objects

    storage_mock.read_json.return_value = {
        'processed_files': [
            'event_old.jsonl',
            'event_new.jsonl',
            'other.txt'
        ]
    }

    assert cleanup_raw_files(storage_mock, 'test_prefix', 'test_key') == 1

    storage_mock.delete_object.assert_called_once_with('event_old.jsonl')
    storage_mock.list_objects.assert_called_once_with('test_prefix')
    storage_mock.read_json.assert_called_once_with('test_key')
