"""
Unit tests for state management module.
Tests watermark read/write functionality for both local and S3 storage.
"""

import pytest
import tempfile
import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch, MagicMock

from etl.state import WatermarkManager


class TestWatermarkManager:
    """Test cases for WatermarkManager class."""
    
    def test_init_with_local_path(self):
        """Test initialization with local path."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = WatermarkManager(state_base=temp_dir)
            assert manager.state_base == temp_dir
            assert not manager.is_s3
            assert manager.watermark_key == "_state/watermark.json"
    
    def test_init_with_s3_path(self):
        """Test initialization with S3 path."""
        manager = WatermarkManager(state_base="s3://bucket/path")
        assert manager.state_base == "s3://bucket/path"
        assert manager.is_s3
        assert manager.watermark_key == "_state/watermark.json"
    
    def test_get_state_path_local(self):
        """Test state path generation for local storage."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = WatermarkManager(state_base=temp_dir)
            expected_path = Path(temp_dir) / "_state" / "watermark.json"
            assert manager._get_state_path() == str(expected_path)
    
    def test_get_state_path_s3(self):
        """Test state path generation for S3 storage."""
        manager = WatermarkManager(state_base="s3://bucket/path")
        expected_path = "s3://bucket/path/_state/watermark.json"
        assert manager._get_state_path() == expected_path
    
    def test_write_watermark_local(self):
        """Test writing watermark to local file system."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = WatermarkManager(state_base=temp_dir)
            test_watermark = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            
            # Write watermark
            result = manager.write_watermark(test_watermark)
            assert result is True
            
            # Verify file was created
            state_path = Path(manager._get_state_path())
            assert state_path.exists()
            
            # Verify content
            with open(state_path, 'r') as f:
                data = json.load(f)
                assert data['watermark'] == test_watermark.isoformat()
                assert 'updated_at' in data
    
    def test_read_watermark_local_exists(self):
        """Test reading watermark from existing local file."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = WatermarkManager(state_base=temp_dir)
            test_watermark = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
            
            # Write watermark first
            manager.write_watermark(test_watermark)
            
            # Read watermark
            result = manager.read_watermark()
            assert result is not None
            assert result.isoformat() == test_watermark.isoformat()
    
    def test_read_watermark_local_not_exists(self):
        """Test reading watermark when local file doesn't exist."""
        with tempfile.TemporaryDirectory() as temp_dir:
            manager = WatermarkManager(state_base=temp_dir)
            result = manager.read_watermark()
            assert result is None
    
    @patch('etl.state.duckdb.connect')
    def test_write_watermark_s3_success(self, mock_connect):
        """Test writing watermark to S3 successfully."""
        # Mock DuckDB connection
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        manager = WatermarkManager(state_base="s3://bucket/path")
        test_watermark = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
        
        # Write watermark
        result = manager.write_watermark(test_watermark)
        
        # Verify DuckDB operations were called
        assert result is True
        mock_con.execute.assert_called()
        mock_con.close.assert_called()
    
    @patch('etl.state.duckdb.connect')
    def test_read_watermark_s3_success(self, mock_connect):
        """Test reading watermark from S3 successfully."""
        # Mock DuckDB connection and results
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        # Mock query results
        mock_con.execute.return_value.fetchone.side_effect = [
            (1,),  # File exists
            ("2025-08-19T12:00:00+00:00",)  # Watermark value
        ]
        
        manager = WatermarkManager(state_base="s3://bucket/path")
        result = manager.read_watermark()
        
        # Verify result
        assert result is not None
        assert result.isoformat() == "2025-08-19T12:00:00+00:00"
        mock_con.close.assert_called()
    
    @patch('etl.state.duckdb.connect')
    def test_read_watermark_s3_not_exists(self, mock_connect):
        """Test reading watermark from S3 when file doesn't exist."""
        # Mock DuckDB connection
        mock_con = MagicMock()
        mock_connect.return_value = mock_con
        
        # Mock file not found
        mock_con.execute.return_value.fetchone.return_value = (0,)
        
        manager = WatermarkManager(state_base="s3://bucket/path")
        result = manager.read_watermark()
        
        # Verify result
        assert result is None
        mock_con.close.assert_called()
    
    def test_write_watermark_failure(self):
        """Test watermark write failure handling."""
        # Use invalid path to trigger failure
        manager = WatermarkManager(state_base="/invalid/path/that/does/not/exist")
        test_watermark = datetime(2025, 8, 19, 12, 0, 0, tzinfo=timezone.utc)
        
        result = manager.write_watermark(test_watermark)
        assert result is False


if __name__ == "__main__":
    pytest.main([__file__])
