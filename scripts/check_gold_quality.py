import argparse

from pyspark.sql import functions as F

from scripts.common import assert_same_rows, read_delta, require, resources
from src.config import (
    ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
    GOLD_CDF_DATA_S3_PATH,
    SILVER_GOLD_CDF_CHECKPOINT_KEY,
    SILVER_STREAMING_DATA_S3_PATH,
    TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
)
from src.manifest import get_delta_version, load_source_version
from src.transformations import (
    aggregate_hourly_bot_activity,
    aggregate_hourly_changes,
    aggregate_page_edit_counts,
    detect_activity_spikes,
    rank_top_edited_pages,
)

PRIMARY = ('hourly_changes', 'hourly_bot_activity', 'page_edit_counts')
DEPENDENT = {
    'top_edited_pages': (
        'page_edit_counts',
        TOP_EDITED_PAGES_CDF_CHECKPOINT_KEY,
        rank_top_edited_pages,
    ),
    'detect_activity_spikes': (
        'hourly_changes',
        ACTIVITY_SPIKES_CDF_CHECKPOINT_KEY,
        detect_activity_spikes,
    ),
}


def check_gold_totals(silver, hourly, bots, pages):
    counts = silver.agg(
        F.count('*'), F.count(F.when(F.col('bot'), 1)), F.count(F.when(F.col('type') == 'edit', 1))
    ).first()
    for df, column, expected in (
        (hourly, 'event_count', counts[0]),
        (bots, 'event_count', counts[0]),
        (bots, 'bot_count', counts[1]),
        (pages, 'edit_count', counts[2]),
    ):
        actual = df.agg(F.coalesce(F.sum(column), F.lit(0))).first()[0]
        require(actual == expected, f'{column}: expected {expected}, got {actual}')


def check_gold_distribution(silver, hourly, bots, pages):
    for actual, transform, metric, keys in (
        (hourly, aggregate_hourly_changes, 'event_count', ['wiki', 'hour']),
        (bots, aggregate_hourly_bot_activity, 'event_count', ['wiki', 'hour']),
        (pages, aggregate_page_edit_counts, 'edit_count', ['wiki', 'hour', 'title']),
    ):
        require(actual.groupBy(*keys).count().filter('count > 1').isEmpty(), 'duplicate gold keys')
        require(
            actual.filter(F.col(metric).isNull() | (F.col(metric) < 0)).isEmpty(), 'invalid count'
        )
        if metric == 'event_count' and 'bot_count' in actual.columns:
            require(
                actual.filter(
                    F.col('bot_count').isNull()
                    | (F.col('bot_count') < 0)
                    | (F.col('bot_count') > F.col(metric))
                    | ~F.col('bot_ratio').eqNullSafe(F.try_divide('bot_count', metric))
                ).isEmpty(),
                'invalid bot metrics',
            )
        assert_same_rows(actual.filter(F.col(metric) > 0), transform(silver))


def check_gold_versions(spark, storage):
    checkpoint = load_source_version(storage, SILVER_GOLD_CDF_CHECKPOINT_KEY)
    require(checkpoint is not None, 'missing cdf checkpoint')
    silver_version = get_delta_version(spark, SILVER_STREAMING_DATA_S3_PATH)
    require(checkpoint[0] <= silver_version, 'checkpoint ahead of silver')
    versions = {
        name: get_delta_version(spark, f'{GOLD_CDF_DATA_S3_PATH}/{name}')
        for name in (*PRIMARY, *DEPENDENT)
    }
    print(f'cdf checkpoint: {checkpoint}; silver version: {silver_version}')
    for name, version in versions.items():
        print(f'{name}: {version}')
    return checkpoint[0], versions


def check_gold_consistency(spark, storage, full=False):
    # run only while gold writers are stopped; a shared checkpoint is not a transaction
    version, versions = check_gold_versions(spark, storage)
    silver = read_delta(spark, SILVER_STREAMING_DATA_S3_PATH, version)
    tables = {
        name: read_delta(spark, f'{GOLD_CDF_DATA_S3_PATH}/{name}', v)
        for name, v in versions.items()
    }
    primary = [tables[name] for name in PRIMARY]
    check_gold_totals(silver, *primary)
    if full:
        check_gold_distribution(silver, *primary)
        for name, (source, key, transform) in DEPENDENT.items():
            checkpoint = load_source_version(storage, key)
            require(
                checkpoint is not None and checkpoint[0] == versions[source],
                f'{name}: stale or missing checkpoint',
            )
            assert_same_rows(tables[name], transform(tables[source], **checkpoint[1]))
    print('gold consistency passed')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('check', choices=['versions', 'totals', 'full'])
    args = parser.parse_args()
    with resources() as (spark, storage):
        if args.check == 'versions':
            check_gold_versions(spark, storage)
        else:
            check_gold_consistency(spark, storage, full=args.check == 'full')


if __name__ == '__main__':
    main()
