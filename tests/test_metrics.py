"""
Unit tests for metrics collection module.
Tests metrics file writing with correct schema and data validation.
"""

import pytest
import tempfile
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch, MagicMock

from etl.metrics import MetricsCollector


class TestMetricsCollector:
    """Test cases for MetricsCollector class."""
    
    def setup_method(self):
        """Set up test data."""
        self.test_metrics = {
            'dag_run_id': 'test_run_123',
            'task_id': 'test_task',
            'run_date': '2025-08-19',
            'start_time': '2025-08-19T12:00:00+00:00',
            'end_time': '2025-08-19T12:01:00+00:00',
            'execution_time_seconds': 60.0,
            'input_rows': 100,
            'output_rows': 95,
            'validation_error_count': 0,
            'validation_errors': None,
            'watermark_before': '2025-08-19T11:59:00+00:00',
            'watermark_after': '2025-08-19T12:01:00+00:00',
            'success': True,
            'created_at': '2025-08-19T12:01:00+00:00'
        }
    
    def test_init_with_local_path(self):
        """Test initialization with local path."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            assert collector.metrics_base == temp_dir
            assert not collector.is_s3
            assert collector.metrics_key == "metrics"
    
    def test_init_with_s3_path(self):
        """Test initialization with S3 path."""
        collector = MetricsCollector(metrics_base="s3://bucket/path")
        assert collector.metrics_base == "s3://bucket/path"
        assert collector.is_s3
        assert collector.metrics_key == "metrics"
    
    def test_collect_run_metrics_success(self):
        """Test collecting metrics for successful run."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            start_time = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            end_time = datetime(2025, 8, 19, 12, 1, 0, tzinfo=timezone.utc)
            watermark_before = datetime(2025, 8, 19, 11, 59, 0, tzinfo=timezone.utc)
            watermark_after = datetime(2025, 8, 19, 12, 1, 0, tzinfo=timezone.utc)
            
            metrics = collector.collect_run_metrics(
                dag_run_id="test_run_123",
                task_id="test_task",
                start_time=start_time,
                end_time=end_time,
                input_rows=100,
                output_rows=95,
                validation_errors=[],
                watermark_before=watermark_before,
                watermark_after=watermark_after
            )
            
            # Verify required fields
            assert metrics['dag_run_id'] == "test_run_123"
            assert metrics['task_id'] == "test_task"
            assert metrics['run_date'] == "2025-08-19"
            assert metrics['input_rows'] == 100
            assert metrics['output_rows'] == 95
            assert metrics['validation_error_count'] == 0
            assert metrics['success'] is True
            assert metrics['execution_time_seconds'] == 60.0
    
    def test_collect_run_metrics_failure(self):
        """Test collecting metrics for failed run."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            start_time = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            end_time = datetime(2025, 8, 19, 12, 0, 30, tzinfo=timezone.utc)
            validation_errors = ["Data quality check failed", "Invalid price value"]
            
            metrics = collector.collect_run_metrics(
                dag_run_id="test_run_123",
                task_id="test_task",
                start_time=start_time,
                end_time=end_time,
                input_rows=100,
                output_rows=0,
                validation_errors=validation_errors,
                watermark_before=None,
                watermark_after=None
            )
            
            assert metrics['validation_error_count'] == 2
            assert metrics['validation_errors'] == "Data quality check failed; Invalid price value"
            assert metrics['success'] is False
            assert metrics['output_rows'] == 0
    
    @patch('etl.metrics.duckdb.connect')
    def test_write_metrics_s3(self, mock_connect):
        """Test writing metrics to S3."""
        # Mock DuckDB connection
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        collector = MetricsCollector(metrics_base="s3://bucket/path")
        
        result = collector.write_metrics(self.test_metrics)
        
        # Verify DuckDB operations were called
        assert result != ""
        mock_con.execute.assert_called()
        mock_con.register.assert_called()
        mock_con.unregister.assert_called()
        mock_con.close.assert_called()
    
    def test_write_metrics_local(self):
        """Test writing metrics to local file system."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            result = collector.write_metrics(self.test_metrics)
            
            # Verify file was created
            assert result != ""
            assert Path(result).exists()
            
            # Verify content
            df_read = pd.read_parquet(result)
            assert len(df_read) == 1
            assert df_read.iloc[0]['dag_run_id'] == 'test_run_123'
            assert df_read.iloc[0]['success'] is True
    
    def test_write_metrics_empty(self):
        """Test writing empty metrics."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            result = collector.write_metrics({})
            
            assert result == ""
    
    def test_metrics_schema_validation(self):
        """Test that metrics contain all required schema fields."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            start_time = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            end_time = datetime(2025, 8, 19, 12, 1, 0, tzinfo=timezone.utc)
            
            metrics = collector.collect_run_metrics(
                dag_run_id="test_run_123",
                task_id="test_task",
                start_time=start_time,
                end_time=end_time,
                input_rows=100,
                output_rows=95,
                validation_errors=[],
                watermark_before=None,
                watermark_after=None
            )
            
            # Verify all required fields are present
            required_fields = [
                'dag_run_id', 'task_id', 'run_date', 'start_time', 'end_time',
                'execution_time_seconds', 'input_rows', 'output_rows',
                'validation_error_count', 'validation_errors', 'watermark_before',
                'watermark_after', 'success', 'created_at'
            ]
            
            for field in required_fields:
                assert field in metrics, f"Missing required field: {field}"
    
    def test_metrics_data_types(self):
        """Test that metrics have correct data types."""
        with tempfile.TemporaryDirectory() as temp_dir:
            collector = MetricsCollector(metrics_base=temp_dir)
            
            start_time = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            end_time = datetime(2025, 8, 19, 12, 1, 0, tzinfo=timezone.utc)
            
            metrics = collector.collect_run_metrics(
                dag_run_id="test_run_123",
                task_id="test_task",
                start_time=start_time,
                end_time=end_time,
                input_rows=100,
                output_rows=95,
                validation_errors=[],
                watermark_before=None,
                watermark_after=None
            )
            
            # Verify data types
            assert isinstance(metrics['dag_run_id'], str)
            assert isinstance(metrics['task_id'], str)
            assert isinstance(metrics['run_date'], str)
            assert isinstance(metrics['execution_time_seconds'], float)
            assert isinstance(metrics['input_rows'], int)
            assert isinstance(metrics['output_rows'], int)
            assert isinstance(metrics['validation_error_count'], int)
            assert isinstance(metrics['success'], bool)


if __name__ == "__main__":
    pytest.main([__file__])
