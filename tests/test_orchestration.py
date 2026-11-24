import pytest

from unittest.mock import MagicMock, patch

from src.pipeline import run


def test_pipeline_failure():
    spark = MagicMock()

    with patch('src.pipeline.configure_spark_with_delta_pip') as mock_configure:
        
        mock_configure.return_value.getOrCreate.return_value = spark

        with patch('src.pipeline.collect_data') as mock_collect, \
            patch('src.pipeline.bronze_to_silver') as mock_bronze, \
            patch('src.pipeline.silver_to_gold') as mock_gold, \
            patch('src.pipeline.cleanup_raw_files') as mock_cleanup:

            mock_bronze.side_effect = RuntimeError('Processing failed')

            with pytest.raises(RuntimeError, match='Processing failed'):
                run()

            mock_collect.assert_called_once()
            mock_bronze.assert_called_once()

            mock_gold.assert_not_called()
            mock_cleanup.assert_not_called()

            spark.stop.assert_called_once()


def test_pipeline_success():
    spark = MagicMock()
    
    with patch('src.pipeline.configure_spark_with_delta_pip') as mock_configure:
        
        mock_configure.return_value.getOrCreate.return_value = spark

        with patch('src.pipeline.collect_data') as mock_collect, \
            patch('src.pipeline.bronze_to_silver') as mock_bronze, \
            patch('src.pipeline.silver_to_gold') as mock_gold, \
            patch('src.pipeline.cleanup_raw_files') as mock_cleanup:

            run()

            mock_collect.assert_called_once()
            mock_bronze.assert_called_once()

            mock_gold.assert_called_once()
            mock_cleanup.assert_called_once()

            spark.stop.assert_called_once()