import json
from pathlib import Path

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
    processed_files_ = sorted(processed_files)

    storage.write_json(checkpoint_key, 
                       {'processed_files': processed_files_})


def load_silver_version(storage: S3Storage, 
                        checkpoint_key: str) -> int | None:
    data = storage.read_json(checkpoint_key)
    if data is not None:
        return data['silver_version']
    return None


def save_silver_version(storage: S3Storage, 
                        checkpoint_key: str, 
                        version: int) -> None:
    storage.write_json(checkpoint_key, 
                       {'silver_version': version})
