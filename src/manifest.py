import json
from pathlib import Path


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


def load_manifest(path: Path) -> set[str]:
    if path.exists():
        with open(path, 'r') as fin:
            d = json.load(fin)
            return set(d['processed_files'])
    return set()


def save_manifest(path: Path, processed_files: set[str]) -> None:
    processed_files_ = sorted(processed_files)
    tmp_path = path.with_suffix('.tmp')

    path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(tmp_path, 'w') as fout:
        json.dump({'processed_files': processed_files_}, fout)

    tmp_path.replace(path)


def load_silver_version(path: Path) -> int | None:
    if path.exists():
        with open(path, 'r') as fin:
            d = json.load(fin)
            return d['silver_version']
    return None


def save_silver_version(path: Path, version: int) -> None:
    tmp_path = path.with_suffix('.tmp')
    
    path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(tmp_path, 'w') as fout:
        json.dump({'silver_version': version}, fout)

    tmp_path.replace(path)