from pathlib import Path
from collections import Counter

import json

EVENTS_RAW = Path('tests/fixtures/events.jsonl')
required_fields = ['id', 'timestamp', 'wiki', 'title', 'bot']


def inspect_events(file_path: Path) -> dict:
    missing_counter = {k: Counter() for k in required_fields}
    unique_events = set()
    duplicate_events = 0
    invalid_key_events = 0
    total_events = 0

    with open(file_path, mode='r') as fin:
        for line in fin:
            event = json.loads(line)

            total_events += 1

            for field in required_fields:
                if field not in event:
                    missing_counter[field]['missing'] += 1
                elif event[field] is None:
                    missing_counter[field]['null'] += 1
                elif isinstance(event[field], str) and len(event[field]) == 0:
                    missing_counter[field]['empty'] += 1

            if ('id' in event and event['id']) and ('wiki' in event and event['wiki']):
                if (event['id'], event['wiki']) not in unique_events:
                    unique_events.add((event['id'], event['wiki']))
                else:
                    duplicate_events += 1
            else:
                invalid_key_events += 1
    
    return {'total_events': total_events,
            'unique_events': len(unique_events),
            'duplicate_events': duplicate_events,
            'invalid_key_events': invalid_key_events,
            'missing_counter': missing_counter}
