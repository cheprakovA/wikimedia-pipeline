from pathlib import Path

from src.event_inspector import inspect_events


# def test_inspect_events():
#     result = inspect_events(Path('tests/fixtures/events.jsonl'))

#     assert result['total_events'] == 5
#     assert result['unique_events'] == 2
#     assert result['duplicate_events'] == 1
#     assert result['invalid_key_events'] == 2


# def test_missing_fields():
#     result = inspect_events(Path('tests/fixtures/events.jsonl'))

#     assert result['missing_counter']['id']['null'] == 1
#     assert result['missing_counter']['id']['missing'] == 0
#     assert result['missing_counter']['id']['empty'] == 0

#     assert result['missing_counter']['wiki']['null'] == 0
#     assert result['missing_counter']['wiki']['missing'] == 1
#     assert result['missing_counter']['wiki']['empty'] == 0
                           