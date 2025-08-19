"""
Integration tests for backfill logic.
Tests DAG run configuration parsing and multiple partition creation.
"""

import pytest
import tempfile
import json
from datetime import datetime, date
from pathlib import Path
from unittest.mock import patch, MagicMock

from etl.main import run
from etl.state import WatermarkManager


class TestBackfillLogic:
    """Test cases for backfill functionality."""
    
    def setup_method(self):
        """Set up test data."""
        self.test_dates = ["2025-08-17", "2025-08-18", "2025-08-19"]
    
    @patch('etl.extract.fetch_markets')
    @patch('etl.transform.transform')
    @patch('etl.load.upsert_parquet')
    @patch('etl.state.WatermarkManager')
    @patch('etl.metrics.MetricsCollector')
    def test_backfill_multiple_dates(self, mock_metrics, mock_watermark, mock_load, mock_transform, mock_extract):
        """Test backfill processing for multiple dates."""
        # Mock dependencies
        mock_extract.return_value = [{"id": "bitcoin", "symbol": "BTC", "price": 45000}]
        mock_transform.return_value = {"symbol": "BTC", "price": 45000}
        mock_load.return_value = "s3://bucket/path/part-0000.parquet"
        mock_watermark_instance = MagicMock()
        mock_watermark_instance.read_watermark.return_value = datetime(2025, 8, 16, 12, 0, 0)
        mock_watermark_instance.write_watermark.return_value = True
        mock_watermark.return_value = mock_watermark_instance
        mock_metrics_instance = MagicMock()
        mock_metrics_instance.collect_run_metrics.return_value = {"dag_run_id": "test"}
        mock_metrics_instance.write_metrics.return_value = "s3://bucket/metrics.parquet"
        mock_metrics.return_value = mock_metrics_instance
        
        # Test backfill for each date
        for test_date in self.test_dates:
            run(
                ingestion_date=test_date,
                dag_run_id=f"backfill_test_{test_date}",
                task_id="test_task"
            )
            
            # Verify upsert was called with correct date
            mock_load.assert_called_with(mock_transform.return_value, test_date)
            
            # Verify metrics were collected
            mock_metrics_instance.collect_run_metrics.assert_called()
            mock_metrics_instance.write_metrics.assert_called()
    
    def test_backfill_date_validation(self):
        """Test backfill date format validation."""
        # Valid dates
        valid_dates = ["2025-08-19", "2025-01-01", "2024-12-31"]
        for date_str in valid_dates:
            try:
                datetime.strptime(date_str, "%Y-%m-%d")
            except ValueError:
                pytest.fail(f"Date {date_str} should be valid")
        
        # Invalid dates
        invalid_dates = ["2025-13-01", "2025-00-01", "invalid-date", "2025/08/19"]
        for date_str in invalid_dates:
            with pytest.raises(ValueError):
                datetime.strptime(date_str, "%Y-%m-%d")
    
    @patch('etl.extract.fetch_markets')
    @patch('etl.transform.transform')
    @patch('etl.load.upsert_parquet')
    def test_backfill_watermark_advancement(self, mock_load, mock_transform, mock_extract):
        """Test that watermark advances correctly during backfill."""
        # Mock dependencies
        mock_extract.return_value = [{"id": "bitcoin", "symbol": "BTC", "price": 45000}]
        mock_transform.return_value = {"symbol": "BTC", "price": 45000}
        mock_load.return_value = "s3://bucket/path/part-0000.parquet"
        
        with tempfile.TemporaryDirectory() as temp_dir:
            # Create watermark manager with local storage
            watermark_manager = WatermarkManager(state_base=temp_dir)
            
            # Initial watermark
            initial_watermark = datetime(2025, 8, 16, 12, 0, 0)
            watermark_manager.write_watermark(initial_watermark)
            
            # Process backfill dates
            for test_date in self.test_dates:
                run(
                    ingestion_date=test_date,
                    dag_run_id=f"backfill_test_{test_date}",
                    task_id="test_task"
                )
            
            # Verify watermark advanced
            final_watermark = watermark_manager.read_watermark()
            assert final_watermark > initial_watermark
    
    @patch('etl.extract.fetch_markets')
    @patch('etl.transform.transform')
    @patch('etl.load.upsert_parquet')
    def test_backfill_metrics_collection(self, mock_load, mock_transform, mock_extract):
        """Test that metrics are collected for each backfill run."""
        # Mock dependencies
        mock_extract.return_value = [{"id": "bitcoin", "symbol": "BTC", "price": 45000}]
        mock_transform.return_value = {"symbol": "BTC", "price": 45000}
        mock_load.return_value = "s3://bucket/path/part-0000.parquet"
        
        with tempfile.TemporaryDirectory() as temp_dir:
            # Process backfill dates
            for test_date in self.test_dates:
                run(
                    ingestion_date=test_date,
                    dag_run_id=f"backfill_test_{test_date}",
                    task_id="test_task"
                )
            
            # Verify metrics files were created
            metrics_dir = Path(temp_dir) / "metrics"
            if metrics_dir.exists():
                metrics_files = list(metrics_dir.rglob("*.parquet"))
                assert len(metrics_files) >= len(self.test_dates)
    
    def test_backfill_date_range_validation(self):
        """Test backfill date range validation logic."""
        # Valid date ranges
        valid_ranges = [
            ("2025-08-17", "2025-08-19"),
            ("2025-01-01", "2025-01-01"),  # Same day
            ("2024-12-31", "2025-01-01"),  # Cross year
        ]
        
        for start_date, end_date in valid_ranges:
            start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
            end_dt = datetime.strptime(end_date, "%Y-%m-%d").date()
            assert start_dt <= end_dt
        
        # Invalid date ranges
        invalid_ranges = [
            ("2025-08-19", "2025-08-17"),  # End before start
            ("2025-08-19", "2025-08-18"),  # End before start
        ]
        
        for start_date, end_date in invalid_ranges:
            start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
            end_dt = datetime.strptime(end_date, "%Y-%m-%d").date()
            assert start_dt > end_dt
    
    @patch('etl.extract.fetch_markets')
    @patch('etl.transform.transform')
    @patch('etl.load.upsert_parquet')
    def test_backfill_error_handling(self, mock_load, mock_transform, mock_extract):
        """Test backfill error handling and recovery."""
        # Mock extract to fail
        mock_extract.side_effect = Exception("API Error")
        
        with pytest.raises(Exception):
            run(
                ingestion_date="2025-08-19",
                dag_run_id="backfill_error_test",
                task_id="test_task"
            )
        
        # Verify error was handled gracefully
        assert mock_extract.called
    
    def test_backfill_config_parsing(self):
        """Test parsing of backfill configuration from DAG run."""
        # Simulate DAG run configuration
        test_configs = [
            {"start_date": "2025-08-17", "end_date": "2025-08-19"},
            {"start_date": "2025-08-19", "end_date": "2025-08-19"},
            {},  # No backfill config
        ]
        
        for config in test_configs:
            start_date = config.get("start_date")
            end_date = config.get("end_date")
            
            if start_date and end_date:
                # Backfill mode
                assert start_date <= end_date
            else:
                # Normal mode
                assert start_date is None or end_date is None


@pytest.fixture
def temp_parquet_files():
    """Fixture to create temporary Parquet files for testing."""
    import pandas as pd
    import duckdb
    
    with tempfile.TemporaryDirectory() as temp_dir:
        # Create test data
        test_data = pd.DataFrame({
            'symbol': ['BTC', 'ETH', 'ADA'],
            'price': [45000.0, 3200.0, 0.45],
            'volume_24h': [25000000000, 15000000000, 800000000],
            'market_cap': [850000000000, 380000000000, 15000000000],
            'price_change_24h': [2.5, -1.2, 1.8],
            'last_updated': [
                datetime(2025, 8, 19, 12, 0, 0),
                datetime(2025, 8, 19, 12, 0, 0),
                datetime(2025, 8, 19, 12, 0, 0)
            ]
        })
        
        # Write test Parquet files
        con = duckdb.connect()
        con.register("test_data", test_data)
        
        # Create multiple date partitions
        for date_str in ["2025-08-17", "2025-08-18", "2025-08-19"]:
            partition_dir = Path(temp_dir) / f"ingestion_date={date_str}"
            partition_dir.mkdir(parents=True, exist_ok=True)
            parquet_path = partition_dir / "part-0000.parquet"
            con.execute(f"COPY test_data TO '{parquet_path}' (FORMAT PARQUET);")
        
        con.close()
        
        yield temp_dir


def test_backfill_partition_validation(temp_parquet_files):
    """Test validation of backfill partitions."""
    # Verify partitions were created
    partition_dirs = list(Path(temp_parquet_files).glob("ingestion_date=*"))
    assert len(partition_dirs) == 3
    
    # Verify each partition has Parquet files
    for partition_dir in partition_dirs:
        parquet_files = list(partition_dir.glob("*.parquet"))
        assert len(parquet_files) > 0
        
        # Verify file is readable
        df = pd.read_parquet(parquet_files[0])
        assert len(df) > 0
        assert 'symbol' in df.columns


if __name__ == "__main__":
    pytest.main([__file__])
