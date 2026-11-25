import pytest
from uuid import uuid4
from src.s3_storage import S3Storage, create_s3_client


@pytest.fixture
def storage():
    client = create_s3_client()
    return S3Storage(client, 'wikimedia')


@pytest.fixture
def test_key(storage: S3Storage):
    key = f'tests/{uuid4().hex}.json'
    yield key
    storage.delete_object(key)


def test_write_read_json(storage: S3Storage, test_key: str):
    data = {'last_event_id': '123'}
    storage.write_json(test_key, data)
    assert storage.read_json(test_key) == data


def test_read_missing_json(storage: S3Storage, test_key: str):
    assert storage.read_json(test_key) is None


def test_overwrite_json(storage: S3Storage, test_key: str):
    data1 = {'last_event_id': '123'}
    storage.write_json(test_key, data1)
    assert storage.read_json(test_key) == data1

    data2 = {'last_event_id': '456'}
    storage.write_json(test_key, data2)
    assert storage.read_json(test_key) == data2


def test_delete_json(storage: S3Storage, test_key: str):
    data = {'last_event_id': '123'}
    storage.write_json(test_key, data)
    assert storage.read_json(test_key) == data

    storage.delete_object(test_key)
    assert storage.read_json(test_key) is None