from pathlib import Path

import requests
import json

URL = 'https://stream.wikimedia.org/v2/stream/recentchange'
SAMPLES_DIR = Path('data/raw')

SAMPLES_DIR.mkdir(parents=True, exist_ok=True)

EVENTS_RAW_FILE = SAMPLES_DIR / 'events.jsonl'

headers = {
    "User-Agent": "WikimediaPipeline/0.1 (contact: carbon340@gmail.com)",
    "Accept": "text/event-stream",
}

with open(EVENTS_RAW_FILE, mode='a', encoding='utf-8') as fout:
    with requests.get(URL,
                    headers=headers,
                    stream=True, 
                    timeout=(5, 30)) as response:
        count = 0

        for line in response.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data:"):
                continue

            event = json.loads(line[6:])
            filename = SAMPLES_DIR / f'events.json'

            fout.write(json.dumps(event, ensure_ascii=False) + "\n")

            count += 1

            if count >= 10:
                break