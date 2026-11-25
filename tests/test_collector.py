from pathlib import Path
from unittest.mock import MagicMock, patch

from requests.exceptions import ConnectionError

from src.collector import collect_data
from src.manifest import load_checkpoint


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


def test_mock_collector(tmp_path: Path):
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

    checkpoint_path = tmp_path / 'collector.json'

    with patch('src.collector.requests.get') as mock_get:
        mock_get.side_effect = [
            first_connection,
            second_connection
        ]


        with patch('src.collector.time.sleep'):
            collect_data(checkpoint_path, tmp_path, 5)
    
        assert mock_get.call_count == 2

        second_call = mock_get.call_args_list[1]
        assert second_call.kwargs['headers']['Last-Event-ID'] == '456'
        

def test_checkpoint(tmp_path: Path):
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

    checkpoint_path = tmp_path / 'collector.json'

    with patch('src.collector.requests.get') as mock_get:
        mock_get.side_effect = [
            first_connection,
            second_connection
        ]

        with patch('src.collector.time.sleep'):
            collect_data(checkpoint_path, tmp_path, 2)
            first_call = mock_get.call_args_list[0]
            assert first_call.kwargs['headers'].get('Last-Event-ID') == None
            
            collect_data(checkpoint_path, tmp_path, 3)
            second_call = mock_get.call_args_list[1]
            assert second_call.kwargs['headers']['Last-Event-ID'] == '567'

            assert mock_get.call_count == 2

        assert len(list(tmp_path.glob('*.jsonl'))) == 2
        assert load_checkpoint(tmp_path / 'collector.json') == '3457'
                    

       



