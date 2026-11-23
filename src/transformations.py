from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_unixtime


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    silver_df = (
        bronze_df
            .select(col('wiki'), 
                    col('id'), 
                    col('title'), 
                    col('type'), 
                    col('bot'), 
                    from_unixtime(col('timestamp')).cast('timestamp').alias('event_timestamp'))
            .filter(col('wiki').isNotNull()
                    & col('id').isNotNull()
                    & col('event_timestamp').isNotNull()
                    & col('type').isNotNull()
                    & (col('wiki') != '')
                    & (col('type') != ''))
            .dropDuplicates(['wiki', 'id'])
    )

    return silver_df