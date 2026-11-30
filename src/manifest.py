import json
from pathlib import Path
from typing import Any

from delta import DeltaTable
from pyspark.sql import SparkSession

from src.s3_storage import S3Storage


def load_checkpoint(path: Path) -> str | None:
    if path.exists():
        with open(path, 'r') as fin:
            d = json.load(fin)
            return d['last_event_id']
    return None


def save_checkpoint(path: Path, event_id: str) -> None:
    tmp_path = path.with_suffix('.tmp')

    path.parent.mkdir(parents=True, exist_ok=True)

    with open(tmp_path, 'w') as fout:
        json.dump({'last_event_id': event_id}, fout)

    tmp_path.replace(path)


def load_manifest(storage: S3Storage, 
                  checkpoint_key: str) -> set[str]:
    data = storage.read_json(checkpoint_key)
    if data is not None:
        return set(data['processed_files'])
    return set()


def save_manifest(storage: S3Storage, 
                  checkpoint_key: str, 
                  processed_files: set[str]) -> None:
    storage.write_json(
        checkpoint_key, 
        {'processed_files': sorted(processed_files)}
    )


def load_source_version(storage: S3Storage, 
                        checkpoint_key: str) -> tuple[int, dict[str, Any]] | None:
    data = storage.read_json(checkpoint_key)
    if data is not None:
        return (
            data['source_version']
            if 'source_version' in data
            else data['silver_version'],
            data.get('params', {})
        )
    return None


def save_source_version(storage: S3Storage, 
                        checkpoint_key: str, 
                        version: int,
                        **saved_params) -> None:
    storage.write_json(checkpoint_key, 
                       {'source_version': version, 'params': saved_params})


def get_delta_version(spark: SparkSession, path: str) -> int:
    latest = DeltaTable.forPath(spark, path) \
        .history(1) \
        .select('version') \
        .first()[0]

    return latest