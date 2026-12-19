import json
import pytest
from pathlib import Path

from src.s3_storage import S3Storage
from src.manifest import load_manifest, save_manifest


def test_missing_manifest(storage: S3Storage, test_key: str):
    assert load_manifest(storage, test_key) == set()


def test_save_and_load_manifest(storage: S3Storage, test_key: str):
    save_manifest(storage, test_key, {'0', '1', '2', '3'})
    processed_files = load_manifest(storage, test_key)

    assert processed_files == {'0', '1', '2', '3'}


def test_overwrite_manifest(storage: S3Storage, test_key: str):
    save_manifest(storage, test_key, {'0', '1', '2'})
    save_manifest(storage, test_key, {'1', '2', '3'})

    processed_files = load_manifest(storage, test_key)
    
    assert processed_files == {'1', '2', '3'}


def test_corrupted_manifest(storage: S3Storage, test_key: str):
    storage.client.put_object(
        Bucket=storage.bucket,
        Key=test_key,
        Body=b'invalid json'
    )

    with pytest.raises(json.JSONDecodeError):
        load_manifest(storage, test_key)


def test_manifest_sorted(storage: S3Storage, test_key: str):
    save_manifest(storage, test_key, {'3', '1', '2'})

    assert storage.read_json(test_key) == {
        'processed_files': ['1', '2', '3']
    }
