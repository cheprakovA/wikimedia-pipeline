from src.s3_storage import S3Storage


def get_latest_committed_batch_id(
    storage: S3Storage,
    checkpoint_key: str,
) -> int | None:
    prefix = f'{checkpoint_key.rstrip("/")}/commits/'
    commits = storage.list_objects(prefix)

    max_batch_id = -1
    
    for commit_path, _ in commits:
        commit_id = commit_path.removeprefix(prefix)

        if commit_id.isdigit():
            max_batch_id = max(max_batch_id, int(commit_id))

    return None if max_batch_id < 0 else max_batch_id