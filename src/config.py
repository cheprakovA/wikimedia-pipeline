from os import getenv


def get_positive_int(name: str, default: int) -> int:

    try:
        env_var = int(getenv(name, default))
    except ValueError:
        raise ValueError(f'{name} must be a positive integer')

    if env_var <= 0:
        raise ValueError(f'{name} must be a positive integer')

    return env_var
    

MAX_EVENTS = get_positive_int('MAX_EVENTS', 30)

RETENTION_DAYS = get_positive_int('RETENTION_DAYS', 7)

SPARK_MASTER = getenv('SPARK_MASTER', 'local[2]')

SPARK_DRIVER_MEMORY = getenv('SPARK_DRIVER_MEMORY', '1g')

SPARK_SHUFFLE_PARTITIONS = get_positive_int('SPARK_SHUFFLE_PARTITIONS', 2)

DELTA_SNAPSHOT_PARTITIONS = get_positive_int('DELTA_SNAPSHOT_PARTITIONS', 2)

BENCHMARK_MODE = getenv('BENCHMARK_MODE', 'false') == 'true'