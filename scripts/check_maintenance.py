from scripts.common import resources
from src.config import BRONZE_SILVER_CHECKPOINT_S3_PATH, BRONZE_STREAMING_DATA_S3_PATH
from src.retention import is_checkpoint_fully_consumed


def check_checkpoint(spark, source_path, checkpoint_path, skip_change_commits=False):
    return is_checkpoint_fully_consumed(spark, source_path, checkpoint_path, skip_change_commits)


def main():
    with resources() as (spark, _):
        print(
            'bronze fully consumed:',
            check_checkpoint(
                spark, BRONZE_STREAMING_DATA_S3_PATH, BRONZE_SILVER_CHECKPOINT_S3_PATH, True
            ),
        )


if __name__ == '__main__':
    main()
