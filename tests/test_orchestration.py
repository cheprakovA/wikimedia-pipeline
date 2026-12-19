import pytest

from unittest.mock import MagicMock, patch

from src.config import S3_BUCKET
from src.pipeline import run


def test_pipeline_failure():
    spark = MagicMock()

    with patch('src.pipeline.create_spark_session') as mock_configure:
        
        mock_configure.return_value = spark

        with (
            patch('src.pipeline.collect') as mock_collect,
            patch('src.pipeline.b2s_pipeline') as mock_bronze,
            patch('src.pipeline.s2g_pipeline') as mock_gold,
            patch('src.pipeline.cleanup_raw_files') as mock_cleanup,
            patch('src.pipeline.create_s3_client') as mock_client,
            patch('src.pipeline.S3Storage') as mock_storage,
            patch('src.pipeline.BENCHMARK_MODE', False)
        ):
            mock_bronze.side_effect = RuntimeError('processing failed')

            with pytest.raises(RuntimeError, match='processing failed'):
                run()

            mock_storage.assert_called_once_with(
                mock_client.return_value, S3_BUCKET
            )

            mock_client.assert_called_once()
            mock_storage.assert_called_once()
            mock_collect.assert_called_once()
            mock_bronze.assert_called_once()
            mock_gold.assert_not_called()
            mock_cleanup.assert_not_called()

            spark.stop.assert_called_once()


def test_pipeline_success():
    spark = MagicMock()
    
    with patch('src.pipeline.create_spark_session') as mock_configure:
        
        mock_configure.return_value = spark

        with (
            patch('src.pipeline.collect') as mock_collect,
            patch('src.pipeline.b2s_pipeline') as mock_bronze,
            patch('src.pipeline.s2g_pipeline') as mock_gold,
            patch('src.pipeline.cleanup_raw_files') as mock_cleanup,
            patch('src.pipeline.create_s3_client') as mock_client,
            patch('src.pipeline.S3Storage') as mock_storage,
            patch('src.pipeline.BENCHMARK_MODE', False)
        ):
            run()

            mock_storage.assert_called_once_with(
                mock_client.return_value, S3_BUCKET
            )

            mock_client.assert_called_once()
            mock_storage.assert_called_once()
            mock_collect.assert_called_once()
            mock_bronze.assert_called_once()
            mock_gold.assert_called_once()
            mock_cleanup.assert_called_once()

            spark.stop.assert_called_once()
