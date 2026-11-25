import json
import pytest
from pathlib import Path
from src.manifest import load_manifest, save_manifest


def test_missing_manifest(tmp_path: Path):
    assert load_manifest(tmp_path / 'manifest.json') == set()


def test_save_and_load_manifest(tmp_path: Path):
    manifest_path = tmp_path / 'manifest.json'
    save_manifest(manifest_path, {'0', '1', '2', '3'})
    processed_files = load_manifest(manifest_path)

    assert processed_files == {'0', '1', '2', '3'}

def test_overwrite_manifest(tmp_path: Path):
    manifest_path = tmp_path / 'manifest.json'
    save_manifest(manifest_path, {'0', '1', '2'})
    save_manifest(manifest_path, {'1', '2', '3'})

    processed_files = load_manifest(manifest_path)
    
    assert processed_files == {'1', '2', '3'}

def test_corrupted_manifest(tmp_path: Path):
    manifest_path = tmp_path / 'manifest.json'
    manifest_path.write_text('invalid json')

    with pytest.raises(json.JSONDecodeError):
        load_manifest(manifest_path)

def test_atomic_save(tmp_path: Path):
    manifest_path = tmp_path / 'manifest.json'
    save_manifest(manifest_path, {'0', '1', '2'})

    assert not manifest_path.with_suffix('.tmp').exists()


