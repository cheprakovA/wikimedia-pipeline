import os
from pathlib import Path

from src.retention import cleanup_raw_files


def test_cleanup_raw_files(tmp_path: Path):
    event_old = (tmp_path / 'event_old.jsonl')
    event_new = (tmp_path / 'event_new.jsonl')
    other = (tmp_path / 'other.jsonl')

    event_old.touch()
    event_new.touch()
    other.touch()

    delta_0 = 60*60*24*10
    delta_1 = 60*60*24

    stat_eo = os.stat(event_old)
    stat_en = os.stat(event_new)
    stat_o = os.stat(other)
    
    os.utime(event_old, times=(stat_eo.st_atime - delta_0, stat_eo.st_mtime - delta_0))
    os.utime(event_new, times=(stat_en.st_atime - delta_1, stat_en.st_mtime - delta_1))
    os.utime(other, times=(stat_o.st_atime - delta_0, stat_o.st_mtime - delta_0))

    assert cleanup_raw_files(tmp_path,) == 1

    assert not event_old.exists()
    assert event_new.exists()
    assert other.exists()
