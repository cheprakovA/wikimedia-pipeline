from datetime import datetime, timezone
import logging
from pathlib import Path
import time

import requests
import json

from requests.exceptions import RequestException

from src.manifest import load_checkpoint, save_checkpoint
from src.s3_storage import S3Storage


URL = 'https://stream.wikimedia.org/v2/stream/recentchange'

headers = {
    'User-Agent': 'WikimediaPipeline/0.1 (contact: carbon340@gmail.com)',
    'Accept': 'text/event-stream',
}


def collect_data(storage: S3Storage, 
                 checkpoint_key: str, 
                 raw_data_dir: Path, 
                 prefix: str,
                 max_events: int = 30) -> None:
    dt_now = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    fname = f'event_{dt_now}.jsonl'
    full_path = raw_data_dir / fname
    '''
    Collects streaming data from Wikimedia and saves it to S3.'''

    checkpoint = storage.read_json(checkpoint_key)

    last_event_id = (
        checkpoint['last_event_id']
        if checkpoint is not None
        else None
    )

    attempts = 0

    with open(full_path, mode='w', encoding='utf-8') as fout:
        count = 0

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

                            pending_data = []
                            pending_event_id = None

                            attempts = 0
                            count += 1

                        if count >= max_events:
                            break

                    if count < max_events:
                        logging.warning('stream closed unexpectedly')
                        attempts += 1
                        if attempts < 5:
                            time.sleep(5)

            except RequestException:
                logging.exception('connection failed')
                attempts += 1
                if attempts < 5:
                    time.sleep(5)

        if count < max_events:
            err_description = f'retry limit reached: collected {count} events'
            logging.error(err_description)
            raise ConnectionError(err_description)

    storage.upload_local_file(full_path, prefix + full_path.name)
    storage.write_json(checkpoint_key, 
                       {'last_event_id': last_event_id})

    full_path.unlink()
    
