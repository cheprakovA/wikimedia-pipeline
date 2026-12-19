from pathlib import Path
from unittest.mock import MagicMock, patch

from requests.exceptions import ConnectionError

from src.s3_storage import S3Storage
from src.collector import collect


def broken_stream():
    yield 'id: 123'
    yield 'data: {"id": 1}'
    yield ''
    yield 'id: 456'
    yield 'data: {"id": 2}'
    yield ''
    yield 'id: 789'
    yield 'data: {"id": 3}'

    raise ConnectionError('Network disconnected')


def stream():
    yield 'id: 123'
    yield 'data: {"id": 1}'
    yield ''
    yield 'id: 567'
    yield 'data: {"id": 2}'
    yield ''

    raise ConnectionError('Network disconnected')


def test_mock_collector(storage: S3Storage, test_key: str, 
                        test_prefix: str, tmp_path: Path):
    first_connection = MagicMock()
    second_connection = MagicMock()

    first_response = MagicMock()
    second_response = MagicMock()

    first_response.status_code = 200
    second_response.status_code = 200

    first_response.iter_lines.return_value = broken_stream()
    second_response.iter_lines.return_value = iter([
        'id: 7654', 
        'data: {"dfjskdf": 7634}', 
        '', 
        'id: 456', 
        'data: {"dfjskdf": 2222}', 
        '',
        'id: 3457', 
        'data: {"dfjskdf": 34126}', 
        ''
    ])

    first_connection.__enter__.return_value = first_response
    second_connection.__enter__.return_value = second_response

    with patch('src.collector.requests.get') as mock_get:
        mock_get.side_effect = [
            first_connection,
            second_connection
        ]

        with patch('src.collector.time.sleep'):
            collect(storage, test_key, tmp_path, test_prefix, 5)
    
        assert mock_get.call_count == 2

        objects = list(storage.list_objects(test_prefix))
        assert len(objects) == 1

        key, _ = objects[0]
        assert key.endswith('.jsonl')

        content = storage.read_text(key)
        assert content is not None
        assert len(content.splitlines()) == 5

        assert storage.read_json(test_key) == {
            'last_event_id': '3457'
        }

        second_call = mock_get.call_args_list[1]
        assert second_call.kwargs['headers']['Last-Event-ID'] == '456'
        

def test_checkpoint(storage: S3Storage, test_key: str, 
                    test_prefix: str, tmp_path: Path):
    first_connection = MagicMock()
    second_connection = MagicMock()
    
    first_response = MagicMock()
    second_response = MagicMock()

    first_response.status_code = 200
    second_response.status_code = 200

    first_response.iter_lines.return_value = stream()
    second_response.iter_lines.return_value = iter([
        'id: 7654', 
        'data: {"dfjskdf": 7634}', 
        '', 
        'id: 456', 
        'data: {"dfjskdf": 2222}', 
        '',
        'id: 3457', 
        'data: {"dfjskdf": 34126}', 
        ''
    ])

    first_connection.__enter__.return_value = first_response
    second_connection.__enter__.return_value = second_response

    with patch('src.collector.requests.get') as mock_get:
        mock_get.side_effect = [
            first_connection,
            second_connection
        ]

        with patch('src.collector.time.sleep'):
            collect(storage, test_key, tmp_path, test_prefix, 2)
            first_call = mock_get.call_args_list[0]
            assert first_call.kwargs['headers'].get('Last-Event-ID') == None
            
            assert storage.read_json(test_key) == {
                'last_event_id': '567'
            }
            
            collect(storage, test_key, tmp_path, test_prefix, 3)
            second_call = mock_get.call_args_list[1]
            assert second_call.kwargs['headers']['Last-Event-ID'] == '567'

            assert mock_get.call_count == 2

        assert len(list(tmp_path.glob('*.jsonl'))) == 0
        assert len(list(storage.list_objects(test_prefix))) == 2

        assert storage.read_json(test_key) == {
            'last_event_id': '3457'
        }
