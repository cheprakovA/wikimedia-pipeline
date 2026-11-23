from pathlib import Path
from collections import Counter

import json

EVENTS_RAW = Path('data/raw/events.jsonl')

types = Counter()
wikis = Counter()

with open(EVENTS_RAW, mode='r') as fin:
    for line in fin:
        event = json.loads(line)
        types[event['type']] += 1
        wikis[event['wiki']] += 1

print(wikis)
