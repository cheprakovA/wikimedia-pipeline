from pathlib import Path

from pyspark.sql import SparkSession


# def test_delta_write_read(spark: SparkSession, tmp_path: Path):
#     path = str(tmp_path / 'delta_table')

#     df = spark.createDataFrame(
#         [('enwiki', 1), ('ruwiki', 2)],
#         ['wiki', 'id']
#     )

#     df.write.format('delta').mode('overwrite').save(path)

#     restored_df = spark.read.format('delta').load(path)

#     assert restored_df.count() == 2
#     assert (tmp_path / 'delta_table' / '_delta_log').exists()


# def test_read_versions(spark: SparkSession, tmp_path: Path):
#     path = str(tmp_path / 'delta_table')

#     df = spark.createDataFrame(
#         [('enwiki', 1), ('ruwiki', 2)],
#         ['wiki', 'id']
#     )
    
#     df.write.format('delta').mode('overwrite').save(path)

#     df = df.union(spark.createDataFrame(
#         [('frwiki', 3), ('dewiki', 4)], 
#         ['wiki', 'id'])
#     )

#     df.write.format('delta').mode('overwrite').save(path)

#     history = spark.sql(f'DESCRIBE HISTORY delta.`{path}`')
#     history.select('version', 'operation').show()

#     v0 = spark.read.format('delta').option('versionAsOf', 0).load(path)
#     v1 = spark.read.format('delta').option('versionAsOf', 1).load(path)

#     assert v0.count() == 2
#     assert v1.count() == 4