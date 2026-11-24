from datetime import datetime, timezone
import logging
from pathlib import Path
import time

import requests
import json

from requests.exceptions import RequestException

from src.config import MAX_EVENTS

URL = 'https://stream.wikimedia.org/v2/stream/recentchange'

SAMPLES_DIR = Path('data/raw')
CHECKPOINTS_PATH = Path('data/checkpoints/collector.json')

SAMPLES_DIR.mkdir(parents=True, exist_ok=True)
CHECKPOINTS_PATH.parent.mkdir(parents=True, exist_ok=True)

headers = {
    'User-Agent': 'WikimediaPipeline/0.1 (contact: carbon340@gmail.com)',
    'Accept': 'text/event-stream',
}


def load_checkpoint(path: Path) -> str | None:
    if path.exists() and path.stat().st_size > 0:
        with open(path, 'r') as fin:
            d = json.load(fin)
            return d.get('last_event_id')


def save_checkpoint(path: Path, event_id: str) -> None:
    tmp_path = path.with_suffix('.tmp')

    with open(tmp_path, 'w') as fout:
        fout.write(json.dumps({'last_event_id': event_id}))

    tmp_path.replace(path)


def collect_data(max_events: int = 30):
    dt_now = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    fname = f'event_{dt_now}.jsonl'
    full_path = SAMPLES_DIR / fname

    attempts = 0

    with open(full_path, mode='w', encoding='utf-8') as fout:
        count = 0
        last_event_id = load_checkpoint(CHECKPOINTS_PATH)

        while count < max_events and attempts < 5:
            pending_event_id = None
            pending_data = []
            request_headers = headers.copy()

            if last_event_id is not None:
                request_headers['Last-Event-ID'] = last_event_id
            try:
                with requests.get(URL,
                                  headers=request_headers,
                                  stream=True, 
                                  timeout=(5, 30)) as response:

                    if response.status_code >= 400:
                        logging.error(response.text)
                    
                    response.raise_for_status()

                    for line in response.iter_lines(decode_unicode=True):                        
                        if line.startswith('id:'):
                            pending_event_id = line[3:].removeprefix(' ')

                        if line.startswith('data:'):
                            pending_data.append(line[5:].removeprefix(' '))

                        if not line and pending_data:
                            event = json.loads('\n'.join(pending_data))

                            fout.write(json.dumps(event, ensure_ascii=False) + '\n')
                            fout.flush()

                            if pending_event_id is not None:
                                last_event_id = pending_event_id
                                save_checkpoint(CHECKPOINTS_PATH, last_event_id)

                            pending_data = []
                            pending_event_id = None

                            attempts = 0
                            count += 1

                        if count >= max_events:
                            break

                    if count < max_events:
                        logging.warning('Stream closed unexpectedly')
                        attempts += 1
                        if attempts < 5:
                            time.sleep(5)

            except RequestException:
                logging.exception('Connection failed')
                attempts += 1
                if attempts < 5:
                    time.sleep(5)

        if count < max_events:
            err_description = f'Retry limit reached: collected {count} events'
            logging.error(err_description)
            raise ConnectionError(err_description)