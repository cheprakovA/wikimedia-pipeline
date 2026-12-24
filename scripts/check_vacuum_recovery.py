from pathlib import Path
from tempfile import TemporaryDirectory

from delta import DeltaTable

from scripts.common import resources
from src.retention import is_checkpoint_fully_consumed


def check_vacuum_recovery(spark):
    # Only disposable local tables; never disable the guard on production paths.
    key = 'spark.databricks.delta.retentionDurationCheck.enabled'
    previous = spark.conf.get(key, 'true')
    with TemporaryDirectory(prefix='wiki-vacuum-') as root:
        source, sink, checkpoint = (
            str(Path(root) / name) for name in ('source', 'sink', 'checkpoint')
        )

        def consume():
            query = (
                spark.readStream.format('delta')
                .option('skipChangeCommits', 'true')
                .load(source)
                .writeStream.format('delta')
                .option('checkpointLocation', checkpoint)
                .trigger(availableNow=True)
                .start(sink)
            )
            try:
                query.awaitTermination()
            finally:
                if query.isActive:
                    query.stop()

        spark.createDataFrame([(1,), (2,), (3,)], 'id long').write.partitionBy('id').format(
            'delta'
        ).save(source)
        consume()
        DeltaTable.forPath(spark, source).delete('id = 1')
        assert not is_checkpoint_fully_consumed(spark, source, checkpoint)
        assert is_checkpoint_fully_consumed(spark, source, checkpoint, True)
        try:
            spark.conf.set(key, 'false')
            DeltaTable.forPath(spark, source).vacuum(0)
        finally:
            spark.conf.set(key, previous)
        spark.createDataFrame([(4,)], 'id long').write.format('delta').mode('append').save(source)
        assert not is_checkpoint_fully_consumed(spark, source, checkpoint, True)
        consume()
        assert sorted(row.id for row in spark.read.format('delta').load(sink).collect()) == [
            1,
            2,
            3,
            4,
        ]


def main():
    with resources() as (spark, _):
        check_vacuum_recovery(spark)


if __name__ == '__main__':
    main()
